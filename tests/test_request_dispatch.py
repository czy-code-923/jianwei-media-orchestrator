import uuid
from fastapi.testclient import TestClient
from psycopg.types.json import Jsonb
from orchestrator import config,db,sync,workflow,management,media
from test_workflow import isolated,IDENT

def request(key='waiting',**changes):
    return {'require_key':key,'revision':1,'status':'accepted','metadata_confirmed':True,'title':'fixture',**IDENT,**changes}

def client_login(client):
    headers={'X-JW-Intent':'admin'}
    response=client.post('/api/login',headers=headers,json={'username':'admin','password':(config.ROOT/'initial-admin.txt').read_text().strip()})
    assert response.status_code==200
    return headers

def test_manual_sync_is_durable_and_does_not_claim_or_duplicate():
    db.save_setting('request_dispatch',{'mode':'manual'})
    with db.tx() as c:sync.ingest(request(),c)
    with db.tx() as c:sync.ingest(request(revision=2),c)
    assert workflow.claim('worker') is None
    with db.tx() as c:
        job=c.execute('SELECT * FROM jobs').fetchone()
        assert job['state']=='blocked' and job['context']['dispatch_hold']
        assert c.execute('SELECT count(*) AS n FROM jobs').fetchone()['n']==1
        receipt=c.execute('SELECT payload FROM outbox').fetchone()['payload']
        assert receipt['stage']=='searching' and receipt['progress']==0 and '尚未下单' in receipt['note']

def test_explicit_execute_releases_hold_but_repeated_sync_does_not_rehold(monkeypatch):
    from orchestrator.api import app
    db.save_setting('request_dispatch',{'mode':'manual'})
    with db.tx() as c:sync.ingest(request(),c)
    monkeypatch.setattr(sync,'pull',lambda:None)
    with TestClient(app) as client:
        headers=client_login(client)
        assert client.get('/api/requests').json()['items'][0]['awaiting_dispatch']
        assert client.post('/api/requests/waiting/execute',headers=headers,json={}).status_code==200
    with db.tx() as c:sync.ingest(request(revision=2),c)
    job=workflow.claim('explicit')
    assert job and not job['context']['dispatch_hold'] and job['state']=='searching'

def test_switching_to_auto_preserves_older_holds_and_leased_jobs():
    from orchestrator.api import app
    active=workflow.create_job('active',IDENT|{'media_id':124})
    with db.tx() as c:sync.ingest(request(),c)
    held=workflow.claim('busy')
    # The independent task is already leased; it cannot be moved by the policy.
    assert held['id']==active['id']
    with TestClient(app) as client:
        headers=client_login(client)
        response=client.put('/api/sync/dispatch',headers=headers,json={'mode':'manual','hold_unstarted':True})
        assert response.status_code==200 and response.json()['held']==1
        assert client.put('/api/sync/dispatch',headers=headers,json={'mode':'auto'}).status_code==200
        assert client.get('/api/sync/status').json()['dispatch_policy']['mode']=='auto'
    with db.tx() as c:
        assert c.execute('SELECT state FROM jobs WHERE id=%s',(active['id'],)).fetchone()['state']=='searching'
        assert c.execute("SELECT state FROM jobs WHERE title='fixture'").fetchone()['state']=='blocked'
    with db.tx() as c:sync.ingest(request('new-auto',media_id=125),c)
    assert workflow.claim('new-worker')['identity']['media_id']==125

def test_rejected_held_request_is_cancelled_and_cannot_be_executed(monkeypatch):
    from orchestrator.api import app
    db.save_setting('request_dispatch',{'mode':'manual'})
    with db.tx() as c:sync.ingest(request(),c)
    with db.tx() as c:sync.ingest(request(status='rejected',revision=2),c)
    monkeypatch.setattr(sync,'pull',lambda:None)
    with TestClient(app) as client:
        headers=client_login(client)
        assert client.post('/api/requests/waiting/execute',headers=headers,json={}).status_code==409
    job=workflow.claim('cancel-worker')
    workflow.step(job)
    with db.tx() as c:assert c.execute('SELECT state FROM jobs').fetchone()['state']=='cancelled'

def test_same_media_active_job_is_not_paused_by_new_manual_request():
    active=workflow.create_job('existing',IDENT)
    db.save_setting('request_dispatch',{'mode':'manual'})
    with db.tx() as c:sync.ingest(request(),c)
    assert workflow.claim('already-running')['id']==active['id']

def test_editing_storage_does_not_release_waiting_request():
    from orchestrator.api import app
    db.save_setting('request_dispatch',{'mode':'manual'})
    with db.tx() as c:
        sync.ingest(request(),c)
        job=c.execute('SELECT * FROM jobs').fetchone()
    with TestClient(app) as client:
        headers=client_login(client)
        assert client.post('/api/jobs/'+str(job['id'])+'/resolve',headers=headers,json={'identity':IDENT,'policy':{'quality':'1080p'}}).status_code==200
        assert client.post('/api/jobs/'+str(job['id'])+'/retry',headers=headers,json={}).status_code==409
        assert client.get('/api/jobs').json()['items'][0]['awaiting_dispatch']
    assert workflow.claim('worker') is None

def test_attach_existing_cloud_skips_downloader_and_enters_verification(monkeypatch):
    db.save_setting('request_dispatch',{'mode':'manual'})
    cid=uuid.uuid4()
    with db.tx() as c:
        c.execute("INSERT INTO connectors(id,kind,name,enabled,config) VALUES(%s,'openlist','fixture',true,'{}')",(cid,))
        sync.ingest(request(),c)
        job=c.execute('SELECT * FROM jobs').fetchone()
    class Cloud:
        def __init__(self,row):pass
        def stat(self,path):return {'is_dir':False,'size':12345}
    monkeypatch.setattr(management,'OpenList',Cloud)
    monkeypatch.setattr(media,'metadata',lambda *args:{})
    management.attach(job['id'],management.Attach(connector_id=cid,path='/Movies/fixture.mkv'))
    ready=workflow.claim('verify-worker')
    assert ready['state']=='verifying' and ready['context']['manual_attached'] and not ready['context']['dispatch_hold']
    assert 'candidate' not in ready['context'] and 'torrent_hash' not in ready['context']

def test_invalid_policy_and_unauthenticated_updates_are_rejected():
    from orchestrator.api import app
    with TestClient(app) as client:
        assert client.put('/api/sync/dispatch',headers={'X-JW-Intent':'admin'},json={'mode':'manual'}).status_code==401
        headers=client_login(client)
        assert client.put('/api/sync/dispatch',headers=headers,json={'mode':'auto','hold_unstarted':True}).status_code==400
        assert client.put('/api/sync/dispatch',headers=headers,json={'mode':'invalid'}).status_code==422

def test_request_source_selection_is_atomic_and_cannot_replace_an_order(monkeypatch):
    from orchestrator.api import app
    sid=uuid.uuid4()
    with db.tx() as c:
        c.execute("INSERT INTO connectors(id,kind,name,enabled,config) VALUES(%s,'rss','explicit fixture',true,'{}')",(sid,))
        sync.ingest(request(),c)
    monkeypatch.setattr(sync,'pull',lambda:None)
    with TestClient(app) as client:
        headers=client_login(client)
        assert client.post('/api/requests/waiting/execute',headers=headers,json={'source_mode':'only','site_ids':[str(sid)]}).status_code==200
        with db.tx() as c:
            job=c.execute('SELECT * FROM jobs').fetchone()
            assert job['policy']['source_mode']=='only' and job['policy']['site_ids']==[str(sid)]
            c.execute("UPDATE jobs SET context=context||%s WHERE id=%s",(Jsonb({'torrent_hash':'existing-order'}),job['id']))
        assert client.post('/api/requests/waiting/execute',headers=headers,json={'source_mode':'auto','site_ids':[]}).status_code==409
        assert client.post('/api/requests/waiting/execute',headers=headers,json={}).status_code==200

def test_request_source_rejects_missing_and_invalid_sources(monkeypatch):
    from orchestrator.api import app
    with db.tx() as c:sync.ingest(request(),c)
    monkeypatch.setattr(sync,'pull',lambda:None)
    with TestClient(app) as client:
        headers=client_login(client)
        assert client.post('/api/requests/waiting/execute',headers=headers,json={'source_mode':'only','site_ids':[]}).status_code==400
        assert client.post('/api/requests/waiting/execute',headers=headers,json={'source_mode':'only','site_ids':[str(uuid.uuid4())]}).status_code==409
        assert client.post('/api/requests/waiting/execute',headers=headers,json={'source_mode':'only','site_ids':['bad']}).status_code==422


def test_global_request_sources_are_snapshots_and_do_not_change_subscriptions():
    from orchestrator.api import app
    from test_sources_and_retention import source
    sid=source();other=source('rss')
    db.save_setting('subscription_dispatch',{'mode':'manual'})
    with TestClient(app) as client:
        headers=client_login(client)
        saved=client.put('/api/sync/dispatch',headers=headers,json={'mode':'auto','source_mode':'only','site_ids':[sid]})
        assert saved.status_code==200 and saved.json()['dispatch_policy']['site_ids']==[sid]
        with db.tx() as c:sync.ingest(request('one'),c)
        first=workflow.claim('existing-worker')
        assert first['policy']['source_mode']=='only' and first['policy']['site_ids']==[sid]
        assert client.put('/api/sync/dispatch',headers=headers,json={'mode':'auto','source_mode':'prefer','site_ids':[other],'apply_unstarted':True}).json()['source_updated']==0
        with db.tx() as c:
            assert c.execute('SELECT policy FROM jobs WHERE id=%s',(first['id'],)).fetchone()['policy']['site_ids']==[sid]
            sync.ingest(request('two',media_id=124),c)
            new=c.execute('SELECT * FROM jobs WHERE id<>%s',(first['id'],)).fetchone()
            assert new['policy']['source_mode']=='prefer' and new['policy']['site_ids']==[other]
        assert db.setting('subscription_dispatch',{})=={'mode':'manual'}
        assert client.put('/api/sync/dispatch',headers=headers,json={'mode':'manual'}).json()['dispatch_policy']['site_ids']==[other]


def test_apply_global_sources_updates_only_unstarted_requests_without_releasing_hold():
    from orchestrator.api import app
    from test_sources_and_retention import source
    sid=source();db.save_setting('request_dispatch',{'mode':'manual'})
    with db.tx() as c:
        sync.ingest(request('held'),c);sync.ingest(request('ordered',media_id=124),c)
        ordered=c.execute("SELECT job_id FROM requests WHERE require_key='ordered'").fetchone()['job_id']
        c.execute("UPDATE jobs SET context=context||'{\"torrent_hash\":\"existing\"}' WHERE id=%s",(ordered,))
    independent=workflow.create_job('independent',IDENT|{'media_id':125})
    with TestClient(app) as client:
        headers=client_login(client)
        result=client.put('/api/sync/dispatch',headers=headers,json={'mode':'auto','source_mode':'only','site_ids':[sid],'apply_unstarted':True})
        assert result.status_code==200 and result.json()['source_updated']==1
        with db.tx() as c:
            held=c.execute("SELECT j.* FROM jobs j JOIN requests r ON r.job_id=j.id WHERE r.require_key='held'").fetchone()
            assert held['policy']['site_ids']==[sid] and held['context']['dispatch_hold'] and held['state']=='blocked'
            assert c.execute('SELECT policy FROM jobs WHERE id=%s',(ordered,)).fetchone()['policy']['site_ids']==[]
            assert c.execute('SELECT policy FROM jobs WHERE id=%s',(independent['id'],)).fetchone()['policy']['site_ids']==[]


def test_global_request_source_validation_rejects_missing_deleted_and_empty_only():
    from orchestrator.api import app
    from test_sources_and_retention import source
    sid=source(deleted=True)
    with TestClient(app) as client:
        headers=client_login(client)
        for selection,status in [({'source_mode':'only','site_ids':[]},400),({'source_mode':'only','site_ids':[sid]},409),({'source_mode':'prefer','site_ids':[str(uuid.uuid4())]},409),({'source_mode':'only','site_ids':['bad']},400)]:
            assert client.put('/api/sync/dispatch',headers=headers,json={'mode':'auto',**selection}).status_code==status
