import json,time,uuid
from datetime import datetime,timezone
from pathlib import Path
import pytest
from psycopg.types.json import Jsonb
from fastapi.testclient import TestClient
from orchestrator import db,config,media,workflow,libraries,replicas,reconcile
from orchestrator.security import seal,digest
from test_workflow import isolated

def connector(root):
    cid=uuid.uuid4()
    with db.tx() as c:c.execute("INSERT INTO connectors(id,kind,name,enabled,config) VALUES(%s,'openlist',%s,true,%s)",(cid,root,Jsonb({'root':root,'redirect_compatible':True})))
    return cid

def test_all_seasons_and_explicit_episode_ranges_exclude_unaired():
    ident={'source':'tmdb','media_id':1,'media_type':'tv','season':0}
    meta={'_seasons':[{'season_number':1,'episodes':[{'episode_number':1,'air_date':'2020-01-01'},{'episode_number':2,'air_date':'2099-01-01'}]}, {'season_number':2,'episodes':[{'episode_number':1,'air_date':'2021-01-01'}]}]}
    assert media.expected_episodes(meta,ident)=={100001,200001}
    assert workflow.coverage([{'name':'Show.S01E01.mkv'},{'name':'Show.S02E01.mkv'}],ident,{100001,200001})
    selected=workflow.select_files([{'name':'Show.S01E01.mkv','size':1},{'name':'Show.S02E01.mkv','size':1}],ident,{100001,200001},'2160p')
    assert len(selected)==2
    season={'_season':{'episodes':[{'episode_number':i,'air_date':'2020-01-01'} for i in range(1,6)]}}
    assert media.expected_episodes(season,ident|{'season':1,'episode_start':3})=={3}
    assert media.expected_episodes(season,ident|{'season':1,'episode_start':3,'episode_end':5})=={3,4,5}
    assert media.asset_key(ident|{'season':1,'episode_start':3})!=media.asset_key(ident|{'season':1})

def test_classification_preserves_existing_identity_and_paths(tmp_path):
    assert libraries.classify({'media_type':'tv'},{'genres':[{'id':16}],'origin_country':['CN']})=='chinese_animation'
    assert libraries.classify({'media_type':'tv'},{'genres':[{'id':16}],'original_language':'ja'})=='japanese_animation'
    assert libraries.classify({'media_type':'movie'},{'genres':[{'id':99}]})=='documentary'
    ident={'media_type':'tv'}
    new=libraries.location(ident,{'origin_country':['CN']},'Fixture')
    assert new==tmp_path/'library/catalog/chinese_tv/Fixture'
    legacy=tmp_path/'library/tv/Fixture';legacy.mkdir(parents=True)
    assert libraries.location(ident,{'origin_country':['CN']},'Fixture')==legacy

def test_music_tracks_are_not_reduced_to_one_file():
    ident={'source':'musicbrainz','media_id':str(uuid.uuid4()),'media_type':'music'}
    rows=[{'name':'01.flac','size':5},{'name':'02.flac','size':5},{'name':'cover.jpg','size':1}]
    assert len(workflow.select_files(rows,ident,[],'any'))==2
    assert workflow.coverage(rows,ident,[])

def test_file_move_keeps_native_id_and_invalidates_link_cache():
    cid=connector('/drive');rid=uuid.uuid4();sha='a'*40
    with db.tx() as c:
        c.execute("INSERT INTO resources(id,asset_key,connector_id,path,size,emby_item_id,emby_source_id,provider_hash,missing_since) VALUES(%s,'one',%s,'/drive/old.mkv',10,'native','version',%s,now())",(rid,cid,sha))
        c.execute("INSERT INTO link_cache(cache_key,connector_id,ciphertext,expires_at,mapping_version) VALUES('x',%s,'x',now()+interval '1 minute',1)",(cid,))
        reconcile.observed(c,{'id':cid},'/drive/new.mkv',{'name':'new.mkv','size':10,'hash_info':{'sha1':sha}})
        row=c.execute('SELECT * FROM resources WHERE id=%s',(rid,)).fetchone()
        assert row['path']=='/drive/new.mkv' and row['emby_item_id']=='native' and row['emby_source_id']=='version' and row['mapping_version']==2
        assert not c.execute('SELECT 1 FROM link_cache').fetchone()

def test_missing_without_stable_fingerprint_never_merges_by_name():
    cid=connector('/drive')
    with db.tx() as c:
        reconcile.observed(c,{'id':cid},'/drive/one/file.mkv',{'name':'file.mkv','size':10})
        reconcile.observed(c,{'id':cid},'/drive/two/file.mkv',{'name':'file.mkv','size':10})
        assert c.execute('SELECT count(*) AS n FROM resources').fetchone()['n']==2


def test_move_reconciles_when_new_directory_was_scanned_first():
    cid=connector('/drive');old=uuid.uuid4();sha='b'*40
    with db.tx() as c:
        c.execute("INSERT INTO resources(id,asset_key,connector_id,path,size,emby_item_id,provider_hash) VALUES(%s,'one',%s,'/drive/old/file.mkv',10,'native',%s)",(old,cid,sha))
        reconcile.observed(c,{'id':cid},'/drive/new/file.mkv',{'size':10,'hash_info':{'sha1':sha}})
        assert c.execute('SELECT count(*) AS n FROM resources').fetchone()['n']==2
        c.execute('UPDATE resources SET missing_since=now() WHERE id=%s',(old,))
        reconcile.observed(c,{'id':cid},'/drive/new/file.mkv',{'size':10,'hash_info':{'sha1':sha}})
        rows=c.execute('SELECT * FROM resources').fetchall()
        assert len(rows)==1 and rows[0]['id']==old and rows[0]['emby_item_id']=='native' and rows[0]['path']=='/drive/new/file.mkv'


def test_replica_cleanup_recovers_after_remote_delete_before_commit(monkeypatch):
    main,secondary,source,target,task,path=replica_fixture()
    with db.tx() as c:c.execute('INSERT INTO remote_delete_receipts(resource_id,proof) VALUES(%s,%s)',(target,Jsonb({'path':path})))
    class Cloud:
        def __init__(self,row):self.row=row
        def stat(self,p):
            if self.row['id']==main:return {'size':10}
            from orchestrator.adapters import UpstreamError
            raise UpstreamError('provider uses generic 500 for missing file',500)
        def call(self,op,body):
            assert op=='list' and body['refresh'] is True
            return {'total':0,'content':None}
    monkeypatch.setattr(replicas,'OpenList',Cloud)
    assert replicas.expire_one()
    with db.tx() as c:assert c.execute('SELECT state FROM remote_delete_receipts').fetchone()['state']=='deleted'

def replica_fixture():
    main=connector('/main');secondary=connector('/secondary');source,target,task=uuid.uuid4(),uuid.uuid4(),uuid.uuid4()
    path='/secondary/见微副本/'+str(task)+'/payload.mp4'
    with db.tx() as c:
        c.execute("INSERT INTO resources(id,asset_key,connector_id,path,size,emby_item_id,emby_source_id,verified_at) VALUES(%s,'one',%s,'/main/payload.mp4',10,'native','version',now())",(source,main))
        c.execute("INSERT INTO resources(id,asset_key,connector_id,path,size,emby_item_id,emby_source_id,verified_at,labels,expires_at) VALUES(%s,'one',%s,%s,10,'native','version',now(),%s,now()-interval '1 day')",(target,secondary,path,Jsonb({'owned_replica':True})))
        c.execute("INSERT INTO replica_tasks(id,source_id,target_id,state,context) VALUES(%s,%s,%s,'completed',%s)",(task,source,secondary,Jsonb({'resource_id':str(target),'retention_days':3})))
    return main,secondary,source,target,task,path

def test_expiring_replica_waits_for_playback_and_keeps_primary(monkeypatch):
    main,secondary,source,target,task,path=replica_fixture();removed=[]
    class Cloud:
        def __init__(self,row):self.row=row
        def stat(self,p):return {'size':10}
        def call(self,op,body):removed.append((self.row['id'],op,body))
    monkeypatch.setattr(replicas,'OpenList',Cloud)
    with db.tx() as c:c.execute("INSERT INTO playback_leases(viewer,item_id,connector_id,state,expires_at) VALUES('viewer','native',%s,'playing',now()+interval '1 minute')",(secondary,))
    assert not replicas.expire_one() and not removed
    with db.tx() as c:
        c.execute('DELETE FROM playback_leases')
        c.execute('UPDATE replica_tasks SET next_run=now()')
    assert replicas.expire_one()
    assert removed==[(secondary,'remove',{'dir':path.rsplit('/',1)[0],'names':['payload.mp4']})]
    with db.tx() as c:
        assert c.execute('SELECT available FROM resources WHERE id=%s',(source,)).fetchone()['available']
        assert c.execute('SELECT retired_at FROM resources WHERE id=%s',(target,)).fetchone()['retired_at']
        assert c.execute('SELECT state FROM remote_delete_receipts').fetchone()['state']=='deleted'
    assert not replicas.expire_one()

def test_expired_replica_is_never_deleted_if_primary_is_missing(monkeypatch):
    main,secondary,source,target,task,path=replica_fixture()
    with db.tx() as c:c.execute('UPDATE resources SET available=false WHERE id=%s',(source,))
    assert not replicas.expire_one()


def test_replica_cleanup_failure_keeps_durable_receipt_and_backs_off(monkeypatch):
    main,secondary,source,target,task,path=replica_fixture()
    class Cloud:
        def __init__(self,row):pass
        def stat(self,p):return {'size':10}
        def call(self,*args):
            from orchestrator.adapters import UpstreamError
            raise UpstreamError('temporary failure',429)
    monkeypatch.setattr(replicas,'OpenList',Cloud)
    assert replicas.expire_one()
    assert not replicas.expire_one()
    with db.tx() as c:
        receipt=c.execute('SELECT * FROM remote_delete_receipts').fetchone()
        assert receipt['state']!='deleted' and receipt['attempts']==1
        assert c.execute('SELECT available FROM resources WHERE id=%s',(source,)).fetchone()['available']
        assert c.execute('SELECT lease_until FROM replica_tasks').fetchone()['lease_until'] is None


def test_qr_confirmation_persists_ready_without_returning_auth_token(monkeypatch):
    from orchestrator.api import app
    from orchestrator import cloud_auth
    sid,cid=uuid.uuid4(),uuid.uuid4();key='cloud_auth:'+str(sid)
    db.save_setting(key,seal({'name':'QR account','mount_path':'/qr','source':'qandroid','token':{'uid':'private-qr-uid','sign':'private-sign','time':1},'expires':time.time()+300,'state':'waiting'}))
    monkeypatch.setattr(cloud_auth,'vendor',lambda *a,**kw:{'status':2})
    captured=[]
    def save(body):
        captured.append(body)
        return {'ok':True,'stage':'ready','connector_id':str(cid)}
    monkeypatch.setattr(cloud_auth.cloud,'save',save)
    with TestClient(app) as client:
        headers={'X-JW-Intent':'admin'}
        client.post('/api/login',headers=headers,json={'username':'admin','password':(config.ROOT/'initial-admin.txt').read_text().strip()})
        response=client.post('/api/cloud/auth/'+str(sid)+'/check',headers=headers,json={})
        assert response.status_code==200 and response.json()['state']=='ready'
        assert 'private-qr-uid' not in response.text
        assert client.post('/api/cloud/auth/115/'+str(sid)+'/check',headers=headers,json={}).json()['state']=='ready'
    from orchestrator.security import unseal
    assert len(captured)==1 and 'token' not in unseal(db.setting(key))


def test_bulk_organize_is_queued_and_move_reuses_native_media(monkeypatch):
    from orchestrator.api import app
    from orchestrator import operations
    cid=connector('/drive');rid=uuid.uuid4()
    with db.tx() as c:c.execute("INSERT INTO resources(id,asset_key,connector_id,path,size,identity) VALUES(%s,'test',%s,'/drive/test.mkv',10,%s)",(rid,cid,Jsonb({'source':'tmdb','media_id':1,'media_type':'movie'})))
    class Cloud:
        def __init__(self,row):pass
        def stat(self,p):return {'size':10}
    monkeypatch.setattr(operations,'OpenList',Cloud)
    with TestClient(app) as client:
        headers={'X-JW-Intent':'admin'}
        client.post('/api/login',headers=headers,json={'username':'admin','password':(config.ROOT/'initial-admin.txt').read_text().strip()})
        assert client.post('/api/resources/bulk-organize',headers=headers,json={'ids':[str(rid)]}).json()['submitted']==1
        assert client.post('/api/resources/bulk-organize',headers=headers,json={'ids':[str(rid)]}).json()['submitted']==0
        with db.tx() as c:c.execute("UPDATE resources SET emby_item_id='native' WHERE id=%s",(rid,))
        response=client.post('/api/resources/'+str(rid)+'/relocate',headers=headers,json={'path':'/drive/new.mkv','confirm_same_version':True})
        assert response.status_code==200
    with db.tx() as c:
        row=c.execute('SELECT * FROM resources WHERE id=%s',(rid,)).fetchone()
        assert row['emby_item_id']=='native' and row['path']=='/drive/new.mkv'

def test_primary_secondary_policy_rejects_duplicate_accounts():
    from orchestrator.operations import storage_policy
    from fastapi import HTTPException
    cid=str(connector('/drive'))
    with pytest.raises(HTTPException):storage_policy({'primary_account':cid,'secondary_accounts':[{'account_id':cid,'retention_days':3}]})

def test_feed_budget_and_tombstone_without_deleting_media():
    from orchestrator.api import app
    cid=connector('/drive');headers={'X-JW-Intent':'admin'}
    with TestClient(app) as client:
        password=(config.ROOT/'initial-admin.txt').read_text().strip();client.post('/api/login',headers=headers,json={'username':'admin','password':password})
        fid=uuid.uuid4()
        response=client.put('/api/feeds/'+str(fid),headers=headers,json={'name':'large budget','url':'https://example.com/rss','config':{'max_size_gb':500,'daily_budget_gb':10000}})
        assert response.status_code==200
        assert client.post('/api/feeds/'+str(fid)+'/delete',headers=headers,json={'confirm':True}).status_code==200
        assert client.get('/api/feeds').status_code==200
        assert client.post('/api/connectors/'+str(cid)+'/delete',headers=headers,json={'confirm':True}).status_code==200
        assert cid not in [x['id'] for x in db.connectors('openlist',enabled=False)]

def test_expired_copy_does_not_enter_gateway_even_when_link_is_cached():
    from orchestrator.gateway import choose
    from fastapi import HTTPException
    main,secondary,source,target,task,path=replica_fixture()
    with db.tx() as c:c.execute('UPDATE resources SET available=false WHERE id=%s',(source,))
    with pytest.raises(HTTPException) as e:choose('native','ua','ip',enforce=False,media_source_id='version')
    assert e.value.status_code==404

def test_rss_release_only_auto_matches_an_explicit_subscription(tmp_path):
    from orchestrator.feeds import entry_identity
    ident={'source':'tmdb','media_id':223911,'media_type':'tv','season':1}
    root=config.ROOT/'metadata'/digest(media.asset_key(ident));root.mkdir(parents=True)
    (root/'metadata.json').write_text(json.dumps({'_aliases':['Renegade Immortal']}))
    with db.tx() as c:c.execute('INSERT INTO subscriptions(id,title,identity,policy,enabled) VALUES(%s,%s,%s,%s,true)',(uuid.uuid4(),'仙逆',Jsonb(ident),Jsonb({})))
    feed={'kind':'rss','config':{}}
    assert entry_identity(feed,'Renegade Immortal S01E170 2160p')['episode']==170
    assert entry_identity(feed,'Other Series S01E170 2160p')=={}

def test_season_poster_is_persisted_with_specific_library_mapping(tmp_path):
    cid=connector('/drive');rid=uuid.uuid4();ident={'source':'tmdb','media_id':1,'media_type':'tv','season':1,'episode':2}
    root=config.ROOT/'metadata'/digest(media.asset_key(ident));root.mkdir(parents=True);(root/'season01-poster.jpg').write_bytes(b'season-cover')
    with db.tx() as c:c.execute("INSERT INTO resources(id,asset_key,connector_id,path,size,identity) VALUES(%s,%s,%s,'/drive/show.S01E02.mkv',10,%s)",(rid,media.asset_key(ident),cid,Jsonb(ident)))
    db.save_setting('gateway_secret',seal({'token':'x'*40}))
    job={'id':uuid.uuid4(),'title':'Fixture','identity':ident}
    paths=media.organize(job,[{'id':str(rid),'connector_id':str(cid),'name':'Show.S01E02.mkv','path':'/drive/show.S01E02.mkv','size':10}],{'_title':'Fixture','origin_country':['CN'],'_season':{'season_number':1,'episodes':[]}})
    target=Path(paths[0]);assert 'catalog/chinese_tv' in target.as_posix() and target.parent.name=='Season 01'
    assert (target.parent/'poster.jpg').read_bytes()==b'season-cover'
    with db.tx() as c:assert c.execute('SELECT labels FROM resources WHERE id=%s',(rid,)).fetchone()['labels']['library_path']==str(target)


def test_virtual_season_gets_saved_poster_uploaded(tmp_path):
    ident={'source':'tmdb','media_id':1,'media_type':'tv','season':1}
    root=config.ROOT/'metadata'/digest(media.asset_key(ident));root.mkdir(parents=True);(root/'season01-poster.jpg').write_bytes(b'season-cover')
    calls=[]
    class Emby:
        def api(self,method,path,**kw):
            calls.append((method,path,kw))
            class Response:
                def json(self):return {'Items':[{'Id':'season','IndexNumber':1,'ImageTags':{}}]}
            return Response()
    assert media.sync_season_covers(Emby(),'series',ident)==1
    assert calls[-1][1]=='/Items/season/Images/Primary' and calls[-1][2]['content']==b'c2Vhc29uLWNvdmVy'


def test_existing_library_notification_uses_real_size_and_cached_identity():
    from orchestrator import notifications
    ident={'source':'tmdb','media_id':1,'media_type':'movie'}
    job=workflow.create_job('fixture',ident|{'season':0})
    with db.tx() as c:
        c.execute("INSERT INTO resources(id,asset_key,path,size,identity,emby_item_id,verified_at) VALUES(%s,'test','/drive/fixture.mkv',12345,%s,'native',now())",(uuid.uuid4(),Jsonb(ident)))
        notifications.enqueue(c,job|{'context':{'emby_id':'native'}},force=True)
        payload=c.execute('SELECT payload FROM notification_outbox').fetchone()['payload']
        assert payload['size']==12345 and payload['identity']==ident


def test_gateway_failed_account_switches_only_to_exact_version_and_caches(monkeypatch):
    import httpx
    from orchestrator import gateway
    from orchestrator.adapters import UpstreamError
    from fastapi import HTTPException
    first,second=connector('/first'),connector('/second');calls=[]
    with db.tx() as c:
        for cid,path,version in [(first,'/first/a.mkv','version'),(second,'/second/a.mkv','version'),(second,'/second/unknown.mkv','')]:
            c.execute("INSERT INTO resources(id,asset_key,connector_id,path,size,emby_item_id,emby_source_id,verified_at) VALUES(%s,'one',%s,%s,10,'native',%s,now())",(uuid.uuid4(),cid,path,version))
        c.execute("UPDATE connectors SET config=config||'{\"weight\":100}'::jsonb WHERE id=%s",(first,))
    class Cloud:
        def __init__(self,row):self.row=row
        def link(self,path,ua,priority=False):
            calls.append((self.row['id'],path))
            if self.row['id']==first:raise UpstreamError('rate limited',429)
            return 'https://example.com/media.mkv'
    monkeypatch.setattr(gateway,'OpenList',Cloud);monkeypatch.setattr(gateway,'endpoint',lambda url:url)
    real_client=httpx.Client
    monkeypatch.setattr(gateway.httpx,'Client',lambda **kw:real_client(transport=httpx.MockTransport(lambda r:httpx.Response(206,headers={'Content-Range':'bytes 0-0/10'},content=b'x'))))
    assert gateway.choose('native','UA','IP','a'*64,media_source_id='version')=='https://example.com/media.mkv'
    assert gateway.choose('native','UA','IP','a'*64,media_source_id='version')=='https://example.com/media.mkv'
    assert calls==[(first,'/first/a.mkv'),(second,'/second/a.mkv')]
    with db.tx() as c:
        assert c.execute('SELECT connector_id FROM playback_leases').fetchone()['connector_id']==second
        assert c.execute('SELECT circuit_until>now() AS open FROM connectors WHERE id=%s',(first,)).fetchone()['open']
    with pytest.raises(HTTPException) as error:gateway.choose('native','UA','IP','b'*64,media_source_id='another-version')
    assert error.value.status_code==404
