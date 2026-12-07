import os,time,uuid
from pathlib import Path
import pytest
from fastapi.testclient import TestClient
from psycopg.types.json import Jsonb
from orchestrator import db,config,workflow,media,sync
from orchestrator.security import seal,unseal,local_path,GuardError,password_hash

@pytest.fixture(autouse=True)
def isolated(tmp_path,monkeypatch):
    if not os.environ.get('JW_DATABASE_URL') or os.environ.get('JW_TEST_MODE')!='disposable':
        pytest.skip('requires a disposable PostgreSQL and JW_TEST_MODE=disposable')
    monkeypatch.setattr(config,'ROOT',tmp_path)
    import orchestrator.security as sec
    monkeypatch.setattr(sec,'ROOT',tmp_path)
    db.migrate()
    with db.tx() as c:
        c.execute('TRUNCATE mirror_heat,download_deletions,playback_demands,operation_leases,administrators,resource_automation,audit,cleanup_receipts,outbox,requests,resources,jobs,subscriptions,index_cursors,account_leases,link_cache,connectors,settings,sessions,rate_limits,feeds,media_operations,search_results,resource_deletions,resource_suppressions,source_search_cache RESTART IDENTITY CASCADE')
    (tmp_path/'staging').mkdir();(tmp_path/'downloads').mkdir()

IDENT={'source':'tmdb','media_id':123,'media_type':'movie'}

def test_secrets_and_path_boundaries(tmp_path):
    cipher=seal({'token':'private-test'})
    assert 'private-test' not in cipher
    assert unseal(cipher)['token']=='private-test'
    source=tmp_path/'downloads'/'x.mp4';source.write_bytes(b'123')
    assert local_path(source,[tmp_path/'downloads'])==source
    outside=tmp_path/'outside';outside.write_bytes(b'x')
    link=tmp_path/'downloads'/'link';link.symlink_to(outside)
    with pytest.raises(GuardError):local_path(link,[tmp_path/'downloads'])
    with pytest.raises(GuardError):local_path(outside,[tmp_path/'downloads'])

def test_job_dedup_and_reclaim():
    a=workflow.create_job('fixture',IDENT)
    b=workflow.create_job('fixture again',IDENT)
    assert a['id']==b['id']
    claim=workflow.claim('one');assert claim['id']==a['id']
    assert workflow.claim('two') is None
    with db.tx() as c:c.execute("UPDATE jobs SET lease_until=now()-interval '1 second'")
    recovered=workflow.claim('two');assert recovered['id']==a['id']
    with pytest.raises(Exception):workflow.transition(claim,'downloading',10)

def test_transactional_outbox_and_cancel():
    item={'require_key':'request-1','revision':1,'status':'accepted','metadata_confirmed':True,'title':'fixture',**IDENT}
    with db.tx() as c:sync.ingest(item,c)
    with db.tx() as c:
        assert c.execute('SELECT count(*) AS n FROM outbox').fetchone()['n']==1
        job=c.execute('SELECT * FROM jobs').fetchone()
    with db.tx() as c:sync.ingest(item|{'status':'rejected','revision':2},c)
    with db.tx() as c:
        assert c.execute('SELECT cancel_requested FROM jobs').fetchone()['cancel_requested']
        assert c.execute('SELECT sent_at FROM outbox').fetchone()['sent_at']

def test_same_episode_different_requests_share_job():
    for key in ['one','two']:
        with db.tx() as c:sync.ingest({'require_key':key,'revision':1,'status':'accepted','metadata_confirmed':True,'title':'same',**IDENT},c)
    with db.tx() as c:
        assert c.execute('SELECT count(*) AS n FROM jobs').fetchone()['n']==1
        assert c.execute('SELECT count(*) AS n FROM requests').fetchone()['n']==2

def test_unsupported_metadata_does_not_block_other_requests():
    pending={'require_key':'bangumi-old','revision':1,'status':'accepted','metadata_confirmed':True,'title':'existing animation','source':'bangumi','media_id':123,'media_type':'tv'}
    with db.tx() as c:
        sync.ingest(pending,c)
        sync.ingest({'require_key':'tmdb-new','revision':1,'status':'accepted','metadata_confirmed':True,'title':'new movie',**IDENT},c)
    with db.tx() as c:
        row=c.execute('SELECT * FROM requests WHERE require_key=%s',('bangumi-old',)).fetchone()
        assert row['job_id'] is None and row['payload']['dispatch_note']
        assert c.execute('SELECT count(*) AS n FROM jobs').fetchone()['n']==1

def test_production_uppercase_wire_status_stays_dispatchable(monkeypatch):
    item={'require_key':'upper-wire','revision':1,'status':'ACCEPTED','metadata_confirmed':True,'title':'fixture','source':'TMDB','media_id':123,'media_type':'MOVIE'}
    with db.tx() as c:sync.ingest(item,c)
    class Remote:
        def api(self,*args,**kwargs):return {'revision':2,'status':'ACCEPTED'}
    monkeypatch.setattr(db,'connectors',lambda kind:[{}])
    monkeypatch.setattr(sync,'adapter',lambda row:Remote())
    assert sync.dispatch_one()
    job=workflow.claim('upper-fixture')
    assert job is not None
    workflow.transition(job,'downloading',10)
    with db.tx() as c:
        assert c.execute('SELECT status FROM requests').fetchone()['status']=='accepted'
        assert c.execute('SELECT count(*) AS n FROM outbox').fetchone()['n']==2

def test_cleanup_requires_all_proofs(tmp_path):
    job=workflow.create_job('fixture',IDENT,{'retain_seeding':True})
    src=tmp_path/'staging'/'fixture.mp4';src.write_bytes(b'valid video bytes')
    old=time.time()-120;os.utime(src,(old,old))
    class Cloud:
        def stat(self,path):return {'size':1}
    with pytest.raises(Exception):media.cleanup(job,str(src),'/fixture.mp4',uuid.uuid4(),Cloud())
    assert src.exists()
    rid=workflow.save_resource(job,None,str(src),src.stat().st_size)
    class CloudOK:
        def stat(self,path):return {'size':src.stat().st_size}
    with pytest.raises(Exception):media.cleanup(job,str(src),'/fixture.mp4',rid,CloudOK())
    assert src.exists()
    from orchestrator.security import digest
    meta=tmp_path/'metadata'/digest(media.asset_key(IDENT))/'metadata.json';meta.parent.mkdir(parents=True);meta.write_text('{}')
    hard=tmp_path/'staging'/'hard';os.link(src,hard)
    assert media.cleanup(job,str(src),'/fixture.mp4',rid,CloudOK())=='retained_hardlink'
    hard.unlink()
    assert media.cleanup(job,str(src),'/fixture.mp4',rid,CloudOK())=='deleted'
    assert not src.exists()
    with db.tx() as c:assert c.execute('SELECT state FROM cleanup_receipts').fetchone()['state']=='deleted'

def test_account_429_circuit(monkeypatch):
    from orchestrator.adapters import account_slot,UpstreamError,Deferred
    cid=uuid.uuid4()
    with db.tx() as c:row=c.execute("INSERT INTO connectors(id,kind,name,enabled,config) VALUES(%s,'openlist','fixture',true,'{}') RETURNING *",(cid,)).fetchone()
    with pytest.raises(UpstreamError):
        with account_slot(row):raise UpstreamError('limited',429,120)
    with pytest.raises(Deferred):
        with account_slot(row):pass
    with db.tx() as c:assert c.execute('SELECT count(*) AS n FROM account_leases').fetchone()['n']==0

def test_http_auth_csrf_and_masking():
    from orchestrator.api import app
    with TestClient(app) as client:
        assert client.get('/health').status_code==200
        assert client.get('/api/overview').status_code==401
        password=(config.ROOT/'initial-admin.txt').read_text().strip()
        assert client.post('/api/login',json={'username':'admin','password':password}).status_code==403
        headers={'X-JW-Intent':'admin'}
        assert client.post('/api/login',json={'username':'admin','password':password},headers=headers).status_code==200
        assert client.get('/api/overview').status_code==200
        assert client.get('/').status_code==200
        assert client.put('/api/settings',headers=headers|{'Origin':'https://evil.invalid'},json={'system':{'paused':False}}).status_code==403
        assert client.get('/api/connectors').status_code==200
        assert client.get('/api/jobs').status_code==200
        assert client.get('/api/resources').status_code==200

def test_episode_coverage_and_title_matching():
    ident={'source':'tmdb','media_id':123,'media_type':'tv','season':2}
    assert not workflow.coverage([{'name':'Show.S02E01.mkv'}],ident,[1,2])
    assert workflow.coverage([{'name':'Show.S02E01.mkv'},{'name':'Show.S02E02.mkv'}],ident,[1,2])
    assert not media.matches({'title':'Other.Show.S02E01'},ident,['Requested Show'])

def test_gateway_needs_internal_key():
    from orchestrator.gateway import app
    with TestClient(app) as client:
        assert client.post('/internal/resolve',json={'emby_item_id':'123'}).status_code==403
        assert client.get('/internal/source/'+str(uuid.uuid4())+'?sig=forged').status_code==403
        assert client.get('/internal/source/'+str(uuid.uuid4())+'/movie.mp4?sig=forged').status_code==403

def test_cloud_strm_preserves_media_suffix(tmp_path):
    job=workflow.create_job('fixture',IDENT)
    db.save_setting('gateway_secret',seal({'token':'fixture-secret-with-at-least-32-characters'}))
    entry={'id':str(uuid.uuid4()),'connector_id':str(uuid.uuid4()),'name':'Movie.2008.mp4','path':'/cloud/Movie.2008.mp4','size':20}
    paths=media.organize(job,[entry],{'_title':'Fixture','overview':''})
    target=Path(paths[0]);assert target.suffix=='.strm'
    assert '/'+entry['name']+'?sig=' in target.read_text()

def test_remote_retry_starts_fresh_outbox_sequence():
    item={'require_key':'retry-request','revision':1,'status':'accepted','metadata_confirmed':True,'title':'fixture',**IDENT}
    with db.tx() as c:sync.ingest(item,c)
    with db.tx() as c:
        previous=c.execute('SELECT id FROM jobs').fetchone()['id']
        c.execute("UPDATE jobs SET state='failed'")
        sync.ingest(item|{'revision':2,'status':'failed'},c)
    with db.tx() as c:sync.ingest(item|{'revision':3},c)
    with db.tx() as c:
        new=c.execute('SELECT job_id,sequence FROM requests').fetchone()
        assert new['job_id']!=previous and new['sequence']==1
        assert c.execute('SELECT count(*) AS n FROM outbox WHERE sent_at IS NULL').fetchone()['n']==1
        sync.ingest(item|{'revision':2,'status':'rejected'},c)
        assert c.execute('SELECT status FROM requests').fetchone()['status']=='accepted'

def test_subscription_manual_and_daily_dedup(monkeypatch):
    from orchestrator import indexer
    sid=uuid.uuid4();identity={'source':'tmdb','media_id':55,'media_type':'tv','season':1}
    with db.tx() as c:c.execute('INSERT INTO subscriptions(id,title,identity,policy,enabled,manual_requested) VALUES(%s,%s,%s,%s,false,true)',(sid,'fixture',Jsonb(identity),Jsonb({'start_episode':2})))
    monkeypatch.setattr(media,'metadata',lambda *a,**k:{'_season':{'episodes':[{'episode_number':1,'air_date':'2020-01-01'},{'episode_number':2,'air_date':'2020-01-02'},{'episode_number':3,'air_date':'2099-01-01'}]}})
    assert indexer.subscriptions(manual_only=True)
    with db.tx() as c:
        job=c.execute('SELECT identity FROM jobs').fetchone()
        assert job['identity']['episode']==2
        c.execute('UPDATE subscriptions SET manual_requested=true,next_run=now()')
    assert indexer.subscriptions(manual_only=True)
    with db.tx() as c:assert c.execute('SELECT count(*) AS n FROM jobs').fetchone()['n']==1

def test_empty_openlist_directory_advances_cursor(monkeypatch):
    from orchestrator import indexer
    cid=uuid.uuid4()
    with db.tx() as c:
        c.execute("INSERT INTO connectors(id,kind,name,enabled,config) VALUES(%s,'openlist','fixture',true,%s)",(cid,Jsonb({'root':'/fixture'})))
    class Cloud:
        def __init__(self,row):pass
        def list(self,*args):return {'content':None,'total':0}
    monkeypatch.setattr(indexer,'OpenList',Cloud)
    assert indexer.one()
    with db.tx() as c:
        row=c.execute('SELECT *,next_run>now() AS delayed FROM index_cursors').fetchone()
        assert row['last_success'] and row['delayed'] and row['failures']==0
    assert not indexer.one()

def test_missing_directory_snapshot_backs_off_and_preserves_index(monkeypatch):
    from orchestrator import indexer
    cid=uuid.uuid4();calls=[]
    with db.tx() as c:
        c.execute("INSERT INTO connectors(id,kind,name,enabled,config) VALUES(%s,'openlist','fixture',true,%s)",(cid,Jsonb({'root':'/fixture'})))
        c.execute("INSERT INTO resources(id,asset_key,connector_id,path,size) VALUES(%s,'existing',%s,'/fixture/movie.mp4',123)",(uuid.uuid4(),cid))
    class Cloud:
        def __init__(self,row):pass
        def list(self,*args):
            calls.append(1)
            return {'content':None,'total':1}
    monkeypatch.setattr(indexer,'OpenList',Cloud)
    assert indexer.one()
    assert not indexer.one() and len(calls)==1
    with db.tx() as c:
        row=c.execute('SELECT *,extract(epoch FROM next_run-now()) AS delay FROM index_cursors').fetchone()
        assert row['failures']==1 and row['last_error'] and row['delay']>=60
        assert row['last_success'] is None
        assert c.execute('SELECT available FROM resources').fetchone()['available']
        c.execute("UPDATE index_cursors SET next_run=now()-interval '1 second'")
    db.save_setting('scan_account_budget',{})  # Simulate elapsed account spacing.
    assert indexer.one()
    with db.tx() as c:assert c.execute('SELECT failures FROM index_cursors').fetchone()['failures']==2

def test_subscription_failure_does_not_lose_manual_request(monkeypatch):
    from orchestrator import indexer
    sid=uuid.uuid4()
    with db.tx() as c:c.execute('INSERT INTO subscriptions(id,title,identity,policy,manual_requested) VALUES(%s,%s,%s,%s,true)',(sid,'fixture',Jsonb({'source':'tmdb','media_id':55,'media_type':'tv','season':1}),Jsonb({})))
    def broken(*a,**k):raise RuntimeError('offline')
    monkeypatch.setattr(media,'metadata',broken)
    assert indexer.subscriptions(manual_only=True)
    with db.tx() as c:
        row=c.execute('SELECT * FROM subscriptions').fetchone()
        assert row['last_error'] and row['lease_until'] is None

def test_seeding_switch_only_stops_owned_completed_torrents(monkeypatch):
    db.save_setting('policy',{'seed_enabled':False})
    stopped=[]
    class Fake:
        def api(self,*args,**kwargs):
            class R:
                def json(self):return [{'hash':'ours','tags':'jw-123','state':'uploading'},{'hash':'other','tags':'foreign','state':'uploading'},{'hash':'already','tags':'jw-456','state':'stoppedUP'}]
            return R()
        def stop(self,h):stopped.append(h)
    monkeypatch.setattr(db,'connectors',lambda kind: [{'id':uuid.uuid4()}])
    monkeypatch.setattr(workflow,'adapter',lambda row:Fake())
    workflow.stop_seeding_if_disabled()
    assert stopped==['ours']
    db.save_setting('policy',{'seed_enabled':True})
    workflow.stop_seeding_if_disabled()
    assert stopped==['ours']

def test_torznab_accepts_copied_full_api_path(monkeypatch):
    from orchestrator.adapters import Torznab
    item=object.__new__(Torznab);item.base='https://index.example/1/api'
    assert item.api_url()=='https://index.example/1/api'
    item.base='https://index.example/api/v2.0/indexers/abc/results/torznab'
    assert item.api_url().endswith('/torznab/api')

def test_torrent_cdn_redirect_is_bounded_and_does_not_forward_credentials(monkeypatch):
    import httpx,socket
    from contextlib import nullcontext
    from orchestrator import adapters
    base=httpx.Client;seen=[]
    def respond(request):
        seen.append(request)
        if request.url.host=='index.example':return httpx.Response(302,headers={'Location':'https://cdn.example/file'})
        return httpx.Response(200,content=b'd4:infodee')
    monkeypatch.setattr(adapters.httpx,'Client',lambda **kw:base(transport=httpx.MockTransport(respond),**kw))
    monkeypatch.setattr(adapters,'account_slot',lambda *a,**k:nullcontext())
    monkeypatch.setattr(socket,'getaddrinfo',lambda host,*a:[(socket.AF_INET,socket.SOCK_STREAM,6,'',(host if host=='127.0.0.1' else '8.8.8.8',443))])
    item=object.__new__(adapters.Adapter);item.host='index.example';item.cfg={};item.row={}
    assert item.download_torrent('https://index.example/file')==b'd4:infodee'
    assert len(seen)==2 and all('Authorization' not in r.headers and 'x-api-key' not in r.headers for r in seen)
    with pytest.raises(ValueError):item.download_torrent('http://127.0.0.1/private')

def test_overview_and_seeding_policy_http():
    from orchestrator.api import app
    with TestClient(app) as client:
        headers={'X-JW-Intent':'admin'}
        password=(config.ROOT/'initial-admin.txt').read_text().strip()
        assert client.post('/api/login',json={'username':'admin','password':password},headers=headers).status_code==200
        r=client.put('/api/settings',headers=headers,json={'policy':{'seed_enabled':False}})
        assert r.status_code==200
        assert client.get('/api/settings').json()['policy']['seed_enabled'] is False
        r=client.get('/api/overview');assert r.status_code==200
        assert all(k in r.json() for k in ['recent_jobs','subscriptions','account_load','total_gb'])
