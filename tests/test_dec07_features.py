import time,uuid,json
from pathlib import Path
import pytest
from psycopg.types.json import Jsonb
from fastapi import HTTPException
from fastapi.testclient import TestClient
from orchestrator import api,db,config,media,recognition,library_routes,libraries,recovery,subtitles,replicas,dynamic_mirrors,gateway
from orchestrator.security import seal,digest,password_hash,password_check
from test_workflow import isolated,IDENT
from test_automation import resource,row
from test_sources_and_retention import source

H={'X-JW-Intent':'admin'}


def account(name='A',slots=6):
    aid=source('openlist')
    with db.tx() as c:c.execute('UPDATE connectors SET name=%s,config=config||%s WHERE id=%s',(name,Jsonb({'root':'/'+name,'driver':'115 Cloud','redirect_compatible':True,'play_max_concurrent':slots,'playback_limit':slots}),aid))
    return next(a for a in db.connectors('openlist') if str(a['id'])==aid)


def mapped(a,name='Movie',item='native'):
    rid=resource('/'+a['name']+'/'+name+'.mkv',IDENT,a['id'],'a'*40,100,True)
    return rid


def test_recovery_code_consumed_once_and_revokes_only_own_sessions(monkeypatch):
    db.save_setting('admin_username','admin');db.save_setting('admin_hash',password_hash('previous-password'))
    db.save_setting('recovery_email:admin',seal({'email':'owner@example.com'}));sent=[]
    monkeypatch.setattr(recovery,'send',lambda to,code:sent.append((to,code)))
    with db.tx() as c:
        c.execute("INSERT INTO sessions(token_hash,expires_at,username) VALUES('old',now()+interval '1 day','admin'),('backup',now()+interval '1 day','backup')")
    with TestClient(api.app) as client:
        assert client.post('/api/recovery/start',json={'username':'unknown','email':'owner@example.com'},headers=H).status_code==200
        assert not sent
        assert client.post('/api/recovery/start',json={'username':'admin','email':'owner@example.com'},headers=H).status_code==200
        code=sent[0][1]
        body={'username':'admin','email':'owner@example.com','code':code,'new_password':'brand-new-password'}
        assert client.post('/api/recovery/reset',json=body,headers=H).status_code==200
        assert client.post('/api/recovery/reset',json=body,headers=H).status_code==400
    assert password_check('brand-new-password',db.setting('admin_hash'))
    with db.tx() as c:assert [x['token_hash'] for x in c.execute('SELECT token_hash FROM sessions').fetchall()]==['backup']


def test_wrong_codes_exhaust_after_five_and_store_no_plaintext(monkeypatch):
    monkeypatch.setattr(recovery,'send',lambda *a:None);recovery.issue('admin','reset','a@example.com')
    with db.tx() as c:
        for _ in range(6):assert not recovery.consume(c,'admin','reset','a@example.com','wrong')
        r=c.execute('SELECT * FROM recovery_codes').fetchone();assert r['attempts']==6 and len(r['code_hash'])==64


def test_directory_route_uses_longest_boundary_and_missing_library_never_falls_back():
    cid=uuid.uuid4();db.save_setting('library_folder_routes',[{'id':'b','account_id':str(cid),'path':'/disk/VIP','library_id':'exclusive','enabled':True},{'id':'a','account_id':str(cid),'path':'/disk/VIP/Films','library_id':'films','enabled':True}])
    assert library_routes.for_resource({'connector_id':cid,'path':'/disk/VIP2/x.mkv'}) is None
    assert library_routes.for_resource({'connector_id':cid,'path':'/disk/VIP/Films/x.mkv'})['library_id']=='films'
    db.save_setting('library_catalog_live',[])
    from orchestrator.adapters import Deferred
    with pytest.raises(Deferred):libraries.binding(IDENT|{'library_id':'gone'},{'_title':'Film'})


def test_custom_library_path_wins_classification(tmp_path):
    db.save_setting('library_catalog_live',[{'id':'private','name':'专属','type':'movies','paths':['/media/jianwei/private']}])
    value=IDENT|{'library_id':'private'}
    assert libraries.location(value,{'original_language':'en'},'Film')==config.ROOT/'library/private/Film'

def test_paused_private_folder_never_falls_back_to_public_classification():
    from orchestrator.adapters import Deferred
    cid=uuid.uuid4()
    db.save_setting('library_folder_routes',[{'id':'private-rule','account_id':str(cid),'path':'/disk/private','library_id':'private','enabled':False}])
    value={'connector_id':cid,'path':'/disk/private/Film.mkv'}
    assert library_routes.for_resource(value)['library_id']=='private'
    with pytest.raises(Deferred):library_routes.require_active(value)
    with pytest.raises(Deferred):library_routes.target(IDENT|{'library_id':'private','library_route_id':'private-rule'})


def test_dedicated_library_rejects_shared_or_nested_public_paths():
    from orchestrator.adapters import Deferred
    db.save_setting('library_catalog_live',[{'id':'public','type':'movies','paths':['/media/jianwei/shared']},{'id':'private','type':'movies','paths':['/media/jianwei/shared/private']}])
    with pytest.raises(Deferred):library_routes.target(IDENT|{'library_id':'private'})
    db.save_setting('library_catalog_live',[{'id':'public','type':'movies','paths':['/media/jianwei/shared']},{'id':'private','type':'movies','paths':['/media/jianwei/shared','/media/jianwei/private']}])
    assert library_routes.target(IDENT|{'library_id':'private'})['paths']==['/media/jianwei/private']


def test_dedup_does_not_merge_across_library_permission_boundaries():
    a=account();one=mapped(a);two=resource('/A/second.mkv',IDENT|{'library_id':'private'},a['id'],'a'*40,100)
    assert recognition.equivalent(row(two)) is None


@pytest.mark.parametrize('sub,ok',[
 ('Breaking.Bad.S02E13.chs.ass',True),('Breaking.Bad.S02E12.chs.ass',False),
 ('other.S02E13.eng.srt',True),('random.srt',False)])
def test_episode_subtitle_association(sub,ok):
    assert subtitles.matches({'path':'/drive/season/Breaking.Bad.S02E13.mkv'},'/drive/season/'+sub)==ok
    assert not subtitles.matches({'path':'/drive/season/Breaking.Bad.S02E13.mkv'},'/drive/unrelated/'+sub)


def test_subtitle_is_local_idempotent_and_refreshes_only_item(monkeypatch,tmp_path):
    a=account();rid=mapped(a);r=row(rid);mapping=config.ROOT/'library/Movie.strm';mapping.parent.mkdir();mapping.write_text('reference')
    with db.tx() as c:
        c.execute('UPDATE resources SET labels=%s WHERE id=%s',(Jsonb({'library_path':str(mapping)}),rid))
        subtitles.observe(c,a,'/A/Movie.chs.srt',{'size':20,'modified':'one'})
    calls=[];monkeypatch.setattr(subtitles,'read',lambda *args:'1\n00:00:00,000 --> 00:00:01,000\n你好'.encode())
    monkeypatch.setattr(subtitles,'discover',lambda *args:None);monkeypatch.setattr(subtitles,'media_refresh',lambda *args:calls.append(args));source('emby')
    assert subtitles.process(row(rid))==1
    assert subtitles.process(row(rid))==0
    assert len(list(mapping.parent.glob('Movie.chi.*.srt')))==1 and len(calls)==1


def test_cold_resource_pressure_demand_dedup_and_runtime_slot_change():
    a=account();rid=mapped(a);r=row(rid)|{'config':a['config']};db.save_setting('gateway_policy',{'dynamic_enabled':True})
    with db.tx() as c:
        for i in range(5):c.execute("INSERT INTO playback_leases(viewer,item_id,connector_id,media_source_id,state,expires_at) VALUES(%s,%s,%s,'v','playing',now()+interval '90 seconds')",(str(i),'unrelated'+str(i),a['id']))
    assert dynamic_mirrors.request([r],'new-viewer')
    assert dynamic_mirrors.request([r],'another-viewer')
    with db.tx() as c:assert c.execute('SELECT count(*) AS n FROM mirror_demands').fetchone()['n']==1
    r['config']=r['config']|{'playback_limit':12,'play_max_concurrent':12}
    assert not dynamic_mirrors.request([r],'later-viewer')


def test_target_chooses_same_provider_low_pressure_and_obeys_switches():
    a=account('A');b=account('B');g=account('G')
    source_r=row(mapped(a))|{'config':a['config']}
    g['config']=g['config']|{'driver':'GoogleDrive'}
    result=dynamic_mirrors.targets(source_r,[a,b,g],replicas.DEFAULT|{'allow_server_copy':True})
    assert result[0]['id']==b['id']
    b['config']['receive_mirror']=False
    assert not dynamic_mirrors.targets(source_r,[a,b,g],replicas.DEFAULT|{'allow_server_copy':False})


def test_enqueue_native_method_retention_snapshot_and_no_duplicate():
    a=account('A');b=account('B');rid=mapped(a)
    first=replicas.enqueue(rid,b['id'],3,dynamic=True);second=replicas.enqueue(rid,b['id'],14,dynamic=True)
    assert first['id']==second['id']
    with db.tx() as c:
        ctx=c.execute('SELECT context FROM replica_tasks').fetchone()['context']
        assert ctx['method']=='cloud115' and ctx['retention_days']==3 and ctx['dynamic']


def test_disabled_account_and_playback_switch_cannot_reserve():
    a=account();rid=mapped(a)
    with db.tx() as c:c.execute('UPDATE connectors SET config=config||%s WHERE id=%s',(Jsonb({'playback_enabled':False}),a['id']))
    assert gateway.reserve(a['id'],'native','viewer','version',rid) is False


def test_tv_season_release_year_is_not_confused_with_series_premiere(monkeypatch):
    from orchestrator import metadata_policy
    parsed={'title':'The New Legends of Monkey','media_type':'tv','season':2,'year':2020}
    values=[{'id':1,'name':parsed['title'],'first_air_date':'2018-01-01'}]
    monkeypatch.setattr(media,'metadata',lambda *args:{'_title':parsed['title'],'_season':{'season_number':2,'air_date':'2020-08-07'}})
    assert len(metadata_policy.exact(values,parsed,'tmdb'))==1
    parsed['year']=2022
    assert not metadata_policy.exact(values,parsed,'tmdb')


def test_complete_collection_and_technical_bracket_names():
    from orchestrator import naming,title_identity
    assert naming.parse('/drive/Orange.Is.the.New.Black.Complete.Series.1080p.NF.WEB-DL/Orange.Is.the.New.Black.S06E09.mkv')['title']=='Orange Is the New Black'
    assert naming.parse('/drive/【1080P重编码中字】十月秘社 第一季.October.Faction.S01.2020.Complete.NF.WEB-DL/October.Faction.S01.2020.E03.mkv')['title']=='十月秘社'
    assert title_identity.sample('/drive/Sample/stormy.2024.2160p.sample.mkv')


@pytest.mark.parametrize('status',[1,0,6])
def test_rapid_never_silently_falls_back_to_full_upload(monkeypatch,status):
    from orchestrator import cloud_mirrors
    a=account('A');b=account('B');rid=mapped(a);r=row(rid)
    task={'id':uuid.uuid4(),'context':{'target_cid':'123','source_fid':'456','method':'cloud115'}}
    class Provider:
        def __init__(self,*args):pass
        def request(self,*args,**kwargs):return {'data':[]}
    monkeypatch.setattr(cloud_mirrors,'Share115',Provider)
    monkeypatch.setattr(cloud_mirrors,'upload_identity',lambda *args:{'userid':'1','userkey':'fixture'})
    monkeypatch.setattr(cloud_mirrors,'init',lambda *args:{'status':status})
    monkeypatch.setattr(replicas,'update',lambda *args:None)
    from orchestrator.adapters import UpstreamError
    with pytest.raises(UpstreamError) as e:cloud_mirrors.step(task,r,a,b)
    assert e.value.permanent and task['context']['rapid_intent']==0
    assert task['context']['requires_full_upload']==(status==1)


def test_rapid_second_pass_is_encrypted_and_not_a_full_video_read(monkeypatch):
    from orchestrator import cloud_mirrors
    from orchestrator.security import unseal
    a=account('A');b=account('B');r=row(mapped(a));task={'id':uuid.uuid4(),'context':{'target_cid':'123','source_fid':'456'}}
    class Provider:
        def __init__(self,*args):pass
        def request(self,*args,**kwargs):return {'data':[]}
    monkeypatch.setattr(cloud_mirrors,'Share115',Provider);monkeypatch.setattr(cloud_mirrors,'upload_identity',lambda *args:{'userid':'1','userkey':'fixture'})
    monkeypatch.setattr(cloud_mirrors,'init',lambda *args:{'status':7,'sign_key':'challenge-secret','sign_check':'1-99'})
    monkeypatch.setattr(replicas,'update',lambda *args:None)
    cloud_mirrors.step(task,r,a,b)
    assert 'challenge-secret' not in task['context']['rapid_challenge']
    assert unseal(task['context']['rapid_challenge'])['range']=='1-99'
    from orchestrator.adapters import UpstreamError
    with pytest.raises(UpstreamError):cloud_mirrors.range_hash(a,'/A/f.mkv','0-1048577',100000000)


def test_unknown_rapid_reply_does_not_retry_an_upload(monkeypatch):
    from orchestrator import cloud_mirrors
    a=account('A');b=account('B');r=row(mapped(a));task={'id':uuid.uuid4(),'context':{'target_cid':'123','source_fid':'456','rapid_intent':int(time.time())}}
    class Provider:
        def __init__(self,*args):pass
        def request(self,*args,**kwargs):return {'data':[]}
    monkeypatch.setattr(cloud_mirrors,'Share115',Provider);monkeypatch.setattr(cloud_mirrors,'init',lambda *args:pytest.fail('must reconcile the receipt first'))
    from orchestrator.adapters import Deferred
    with pytest.raises(Deferred):cloud_mirrors.step(task,r,a,b)


def test_file_validation_error_does_not_year_long_circuit_break_account():
    from orchestrator.adapters import account_slot,UpstreamError
    a=account()
    with pytest.raises(UpstreamError):
        with account_slot(a):raise UpstreamError('one malformed file',permanent=True)
    with db.tx() as c:
        row=c.execute('SELECT circuit_until FROM connectors WHERE id=%s',(a['id'],)).fetchone()
        assert not row['circuit_until'] or row['circuit_until'].timestamp()<time.time()+86400


def test_auth_error_still_requires_reauthorization():
    from orchestrator.adapters import account_slot,UpstreamError
    a=account()
    with pytest.raises(UpstreamError):
        with account_slot(a):raise UpstreamError('not authenticated',401,permanent=True)
    with db.tx() as c:assert c.execute('SELECT circuit_until>now() AS blocked FROM connectors WHERE id=%s',(a['id'],)).fetchone()['blocked']


def test_subtitles_use_anonymous_link_without_requiring_web_proxy(monkeypatch):
    import httpx
    from contextlib import nullcontext
    class Drive:
        def __init__(self,*args):pass
        def link(self,*args):return 'https://subtitle.example/track.ass'
        def proxy_link(self,*args):pytest.fail('anonymous subtitle must not require web_proxy')
    class Client:
        def __init__(self,**kw):pass
        def __enter__(self):return self
        def __exit__(self,*args):pass
        def stream(self,*args,**kw):return nullcontext(httpx.Response(200,content=b'[Script Info]',headers={'content-type':'text/plain'}))
    monkeypatch.setattr(subtitles,'OpenList',Drive);monkeypatch.setattr(subtitles.httpx,'Client',Client)
    monkeypatch.setattr(subtitles,'endpoint',lambda *a,**kw:None)
    assert subtitles.read({},'/disk/movie.ass',13)==b'[Script Info]'


def test_rapid_response_trailer_is_not_passed_as_an_aes_block(monkeypatch):
    from orchestrator import cloud_mirrors
    import p115cipher,httpx
    from contextlib import nullcontext
    class Provider:
        def __init__(self,*args):self.cookie='test-cookie'
    class Client:
        def __init__(self,**kw):pass
        def __enter__(self):return self
        def __exit__(self,*args):pass
        def post(self,*args,**kw):return httpx.Response(200,content=b'X'*208+b'T'*12)
    def decrypt(raw):
        assert raw==b'X'*208
        return b'{"status":7}'
    from orchestrator import adapters
    monkeypatch.setattr(cloud_mirrors,'Share115',Provider);monkeypatch.setattr(cloud_mirrors.httpx,'Client',Client)
    monkeypatch.setattr(adapters,'account_slot',lambda *args:nullcontext())
    monkeypatch.setattr(p115cipher,'make_upload_payload',lambda *args:{'params':{},'data':b''})
    monkeypatch.setattr(p115cipher,'ecdh_aes_decrypt',decrypt)
    assert cloud_mirrors.init({}, {})['status']==7


def test_emby_subtitle_refresh_uses_supported_local_validation_modes(monkeypatch):
    from orchestrator import adapters
    calls=[]
    class Native:
        def __init__(self,*args):pass
        def changed(self,paths):calls.append(paths)
        def api(self,method,path,**kw):
            assert path=='/Items/7/Refresh'
            assert kw['params']['MetadataRefreshMode']==kw['params']['ImageRefreshMode']=='ValidationOnly'
    monkeypatch.setattr(adapters,'Emby',Native)
    subtitles.media_refresh({},'7',config.ROOT/'library/show/episode.strm')
    assert calls==[['/media/jianwei/show/episode.strm']]


def test_subtitle_notification_retries_without_downloading_track_again(monkeypatch):
    a=account();rid=mapped(a);mapping=config.ROOT/'library/Movie.strm';mapping.parent.mkdir();mapping.write_text('reference')
    with db.tx() as c:
        c.execute('UPDATE resources SET labels=%s WHERE id=%s',(Jsonb({'library_path':str(mapping),'subtitles_notified_at':1}),rid))
        subtitles.observe(c,a,'/A/Movie.eng.srt',{'size':3,'modified':'one'})
    reads=[];calls=[]
    monkeypatch.setattr(subtitles,'read',lambda *args:reads.append(1) or b'abc')
    monkeypatch.setattr(subtitles,'discover',lambda *args:None);source('emby')
    def notify(*args):
        calls.append(1)
        if len(calls)==1:raise RuntimeError('temporary native outage')
    monkeypatch.setattr(subtitles,'media_refresh',notify)
    with pytest.raises(RuntimeError):subtitles.process(row(rid))
    assert row(rid)['labels']['subtitles_notified_at']==0
    assert subtitles.process(row(rid))==0
    assert len(reads)==1 and len(calls)==2 and row(rid)['labels']['subtitles_notified_at']>1


def test_foreground_link_waits_for_inflight_background_without_overbooking():
    import threading
    from orchestrator.adapters import account_slot
    a=account();lease=uuid.uuid4()
    with db.tx() as c:c.execute("INSERT INTO account_leases(id,connector_id,scope,expires_at) VALUES(%s,%s,'api',now()+interval '1 minute')",(lease,a['id']))
    def finish():
        with db.tx() as c:c.execute('DELETE FROM account_leases WHERE id=%s',(lease,))
    timer=threading.Timer(.2,finish);timer.start()
    try:
        with account_slot(a,'link'):
            with db.tx() as c:
                active=c.execute("SELECT scope FROM account_leases WHERE connector_id=%s AND scope IN ('api','link') AND expires_at>now()",(a['id'],)).fetchall()
                assert [x['scope'] for x in active]==['link']
    finally:timer.join()


def test_hot_and_cold_retention_are_independent_and_legacy_compatible():
    db.save_setting('gateway_policy',{'retention_days':7})
    assert replicas.policy()['hot_retention_days']==replicas.policy()['cold_retention_days']==7
    db.save_setting('gateway_policy',{'retention_days':3,'hot_retention_days':5,'cold_retention_days':1})
    assert replicas.policy()['hot_retention_days']==5 and replicas.policy()['cold_retention_days']==1


def test_owned_replica_tree_is_never_discovered_as_new_media(monkeypatch):
    from orchestrator import indexer,scan_schedule
    a=account('A')
    with db.tx() as c:
        c.execute("INSERT INTO index_cursors(connector_id,path) VALUES(%s,'/A')",(a['id'],))
        cursor=c.execute("SELECT * FROM index_cursors WHERE connector_id=%s AND path='/A'",(a['id'],)).fetchone()
    class Drive:
        def __init__(self,*args):pass
        def list(self,*args):return {'total':1,'content':[{'name':'见微副本','is_dir':True}]}
    monkeypatch.setattr(scan_schedule,'claim',lambda:(a,cursor));monkeypatch.setattr(indexer,'OpenList',Drive)
    assert indexer.one()
    with db.tx() as c:
        assert c.execute('SELECT count(*) AS n FROM index_cursors').fetchone()['n']==1
        assert c.execute('SELECT count(*) AS n FROM resources').fetchone()['n']==0


def test_copy_of_temporary_replica_is_anchored_to_original_not_expiring_parent():
    a=account('A');b=account('B');c=account('C');primary=mapped(a);copy=mapped(b)
    with db.tx() as conn:conn.execute('UPDATE resources SET labels=labels||%s WHERE id=%s',(Jsonb({'owned_replica':True,'strm_anchor':str(primary),'replica_of':str(primary)}),copy))
    task=replicas.enqueue(copy,c['id'],1,dynamic=True)
    with db.tx() as conn:
        saved=conn.execute('SELECT * FROM replica_tasks WHERE id=%s',(uuid.UUID(task['id']),)).fetchone()
    assert saved['source_id']==primary and saved['context']['retention_days']==1
