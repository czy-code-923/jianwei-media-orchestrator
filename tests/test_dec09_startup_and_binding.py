import json,time,uuid
import pytest,httpx
from psycopg.types.json import Jsonb
from test_workflow import isolated
from test_dec07_features import account,mapped
from orchestrator import db,naming,title_identity,metadata_policy,libraries,probe_guard,replicas
from orchestrator.adapters import UpstreamError,VerifiedMediaURL


def test_numeric_title_and_independent_release_year_survive_repeated_normalization():
    p=naming.parse('/电影/唐探1900 (2025)/唐探1900.Detective.Chinatown.1900.2025.2160p.HEVC.mkv')
    assert p['year']==2025 and p['title']=='唐探1900'
    assert '1900' in p['file_title']
    assert title_identity.matches_names(p['file_title'],['唐探1900','Detective Chinatown 1900'])
    assert title_identity.queries('三级警戒Code 3')[:2]==['三级警戒','Code 3']


def test_parent_original_release_year_is_evidence_not_arbitrary_fuzzy_match():
    p=naming.parse('/电影/热烈 (2023)/One-and-Only.2025.2160p.WEB-DL.mkv')
    assert p['year_candidates']==[2025,2023]
    values=[{'id':1,'title':'热烈','release_date':'2023-07-28'}]
    assert metadata_policy.exact(values,p,'tvmaze')==values
    assert not metadata_policy.exact([{'id':2,'title':'热烈2','release_date':'2023-07-28'}],p,'tvmaze')


def test_parent_marketing_date_does_not_replace_explicit_original_release_date():
    p=naming.parse('/2025年电影/热烈 (2023) [2025年流媒体版][喜剧][黄渤 王一博] 4K 纯净版/One-and-Only.2025.2160p.WEB-DL.mkv')
    assert p['title']=='热烈' and p['file_title']=='One-and-Only'
    assert p['year_candidates']==[2025,2023]
    assert naming.clean_title('Fight.Club.(1999).[2025 Remaster].2160p')=='Fight Club'
    assert naming.parse('/电影/唐探1900 (2025)/唐探1900.Detective.Chinatown.1900.2025.2160p.mkv')['year']==2025


def test_library_read_after_sync_is_local_and_does_not_fail_behind_import(monkeypatch):
    from fastapi import FastAPI
    app=FastAPI();libraries.install(app,lambda:None)
    db.save_setting('library_catalog_live',[{'id':'52','name':'音乐','type':'music','paths':['/media/jianwei/catalog/music']}])
    monkeypatch.setattr(libraries,'adapter',lambda row:pytest.fail('settings read must not issue cloud/Emby request'))
    sync=next(r.endpoint for r in app.routes if r.path=='/api/libraries/sync')
    assert sync()['state']=='queued'
    read=next(r.endpoint for r in app.routes if r.path=='/api/libraries')
    value=read();assert value['sync']['state']=='queued'
    assert next(x for x in value['items'] if x['key']=='music')['compatible']


def test_probe_uses_background_budget_and_zero_setting():
    from fastapi import HTTPException
    a=account();rid=mapped(a)
    with db.tx() as c:
        c.execute("UPDATE connectors SET config=config||%s WHERE id=%s",(Jsonb({'probe_limit':0}),a['id']))
        r=c.execute('SELECT * FROM resources WHERE id=%s',(rid,)).fetchone()
    with probe_guard.permission(r['emby_item_id']):
        with pytest.raises(HTTPException):probe_guard.require_permission(r)
    with db.tx() as c:
        c.execute("UPDATE connectors SET config=config||%s WHERE id=%s",(Jsonb({'probe_limit':1,'background_limit':1}),a['id']))
        c.execute("INSERT INTO account_leases(id,connector_id,scope,expires_at) VALUES(%s,%s,'download',now()+interval '1 minute')",(uuid.uuid4(),a['id']))
    with probe_guard.permission(r['emby_item_id']):
        with pytest.raises(HTTPException):probe_guard.require_permission(r)


def test_confirmed_copy_read_retry_is_short_and_history_survives_success(monkeypatch):
    a,b=account('A'),account('B');rid=mapped(a)
    with db.tx() as c:
        tid=uuid.uuid4();c.execute("INSERT INTO replica_tasks(id,source_id,target_id,state,context) VALUES(%s,%s,%s,'verifying',%s)",(tid,rid,b['id'],Jsonb({'method':'share115','cloud_received':True})))
    monkeypatch.setattr(replicas,'step',lambda task:(_ for _ in ()).throw(UpstreamError('temporary Range verification error',503)))
    assert replicas.one()
    with db.tx() as c:t=c.execute('SELECT * FROM replica_tasks WHERE id=%s',(tid,)).fetchone()
    assert t['attempts']==1 and t['context']['retry_history'][-1]['delay']==2
    assert t['next_run'].timestamp()<time.time()+3
    assert t['context']['retry_history'][-1]['status']==503


@pytest.mark.parametrize('priority,scope',[(False,'api'),(True,'link')])
def test_native_download_requires_exact_identity_and_anonymous_bytes(monkeypatch,priority,scope):
    from orchestrator import cloud_links,network_pool,feeds
    from contextlib import contextmanager
    from p115cipher import rsa_encrypt
    a=account();seen=[];slots=[]
    monkeypatch.setattr(feeds,'Share115',lambda row:type('Auth',(),{'cookie':'test-only'})())
    monkeypatch.setattr(cloud_links,'account_slot',lambda row,kind:slots.append(kind) or __import__('contextlib').nullcontext())
    monkeypatch.setattr('p115cipher.rsa_decrypt',lambda *x:json.dumps({'123':{'file_name':'Movie.mkv','file_size':'100','url':{'url':'https://cdn.example.test/file'}}}).encode())
    class Client:
        def post(self,*a,**kw):return httpx.Response(200,json={'state':True,'data':'encrypted'})
    @contextmanager
    def client():yield Client()
    monkeypatch.setattr(network_pool,'provider_client',client)
    monkeypatch.setattr(cloud_links,'anonymous_media_link',lambda url,ua:seen.append((url,ua)) or VerifiedMediaURL(url,100,ua))
    monkeypatch.setattr('orchestrator.security.endpoint',lambda *x,**kw:x[0])
    assert cloud_links.download(a,'123','abcdefghijklmnopq','Movie.mkv',100,'player',priority=priority)
    assert slots==[scope]
    assert seen==[('https://cdn.example.test/file','player')]
    with pytest.raises(UpstreamError):cloud_links.download(a,'123','abcdefghijklmnopq','Different.mkv',100,'player')


def test_no_catalog_music_has_honest_local_identity_and_dedicated_library():
    from orchestrator import music,media
    a=account('B');rid=mapped(a)
    db.save_setting('library_folder_routes',[{'id':'route','account_id':str(a['id']),'path':'/B/见微媒体库/音乐','library_id':'52','enabled':True}])
    with db.tx() as c:r=c.execute('SELECT * FROM resources WHERE id=%s',(rid,)).fetchone()
    r['path']='/B/见微媒体库/音乐/说唱社-【说唱练歌房】莫愁乡_亚细亚旷世奇才｜纯-20250719113503 (1).mp3'
    identity=music.identify_local(r)
    assert identity['source']=='local_music' and media.valid_identity(identity)
    assert identity['library_id']=='52' and identity['library_route_id']=='route'
    assert music.local_metadata(identity)['_title']=='莫愁乡'
    assert music.identify_local(r)==identity


def test_only_matching_full_release_folder_can_yield_to_explicit_filename_scope():
    p=naming.parse('/drive/Voltron.Legendary.Defender.2018.S08.1080p/Voltron.Legendary.Defender.2018.S07E09.1080p.mkv')
    assert p['season']==7 and p['episode']==9 and p.get('season_evidence')
    assert naming.parse('/drive/Voltron/Season 08/Other.S07E09.mkv').get('manual_reason')
