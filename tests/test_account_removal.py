import uuid
import pytest
from fastapi.testclient import TestClient
from psycopg.types.json import Jsonb
from orchestrator import db,gateway,cloud
from orchestrator.api import app,admin
from orchestrator.security import seal
from test_workflow import isolated

def account():
    cid=uuid.uuid4()
    with db.tx() as c:c.execute("INSERT INTO connectors(id,kind,name,enabled,config,secret) VALUES(%s,'openlist','fixture',true,%s,%s)",(cid,Jsonb({'root':'/fixture','managed_cloud':True}),seal({'token':'disposable'})))
    return cid

@pytest.fixture
def client():
    app.dependency_overrides[admin]=lambda:True
    try:yield TestClient(app,headers={'X-JW-Intent':'admin'})
    finally:app.dependency_overrides.clear()

def test_disabled_or_removed_snapshot_never_reserves_playback():
    cid=account()
    with db.tx() as c:c.execute('UPDATE connectors SET enabled=false WHERE id=%s',(cid,))
    assert not gateway.reserve(cid,'film','viewer')
    with db.tx() as c:
        c.execute("UPDATE connectors SET enabled=true,config=config||'{\"deleting\":true}'::jsonb WHERE id=%s",(cid,))
    assert not gateway.reserve(cid,'film','viewer')
    with db.tx() as c:assert c.execute('SELECT count(*) AS n FROM playback_leases').fetchone()['n']==0

@pytest.mark.parametrize('policy_key',['policy','gateway_policy'])
def test_remove_referenced_account_is_blocked_before_any_unmount(client,monkeypatch,policy_key):
    cid=account()
    monkeypatch.setattr(cloud,'Control',lambda:pytest.fail('Referenced account must not be unmounted'))
    db.save_setting(policy_key,{'primary_account':str(cid)} if policy_key=='policy' else {'target_accounts':[str(cid)]})
    assert client.post(f'/api/connectors/{cid}/delete',json={'confirm':True}).status_code==409
    db.save_setting(policy_key,{})
    with db.tx() as c:c.execute('INSERT INTO subscriptions(id,title,identity,policy,enabled) VALUES(%s,\'fixture\',\'{}\',%s,true)',(uuid.uuid4(),Jsonb({'secondary_accounts':[{'account_id':str(cid),'retention_days':3}]})))
    assert client.post(f'/api/connectors/{cid}/delete',json={'confirm':True}).status_code==409
    with db.tx() as c:
        c.execute('UPDATE subscriptions SET enabled=false')
        c.execute("INSERT INTO feeds(id,name,kind,secret,config,enabled) VALUES(%s,'fixture','share',%s,%s,true)",(uuid.uuid4(),seal({}),Jsonb({'policy':{'primary_account':str(cid)}})))
    assert client.post(f'/api/connectors/{cid}/delete',json={'confirm':True}).status_code==409
    with db.tx() as c:assert c.execute('SELECT enabled FROM connectors WHERE id=%s',(cid,)).fetchone()['enabled']

def test_failed_unmount_stays_quarantined_and_test_cannot_reactivate(client,monkeypatch):
    cid=account()
    def unavailable():raise RuntimeError('disposable provider outage')
    monkeypatch.setattr(cloud,'Control',unavailable)
    response=client.post(f'/api/connectors/{cid}/delete',json={'confirm':True})
    assert response.status_code==503
    with db.tx() as c:
        row=c.execute('SELECT enabled,config,secret FROM connectors WHERE id=%s',(cid,)).fetchone()
        assert not row['enabled'] and row['config']['deleting'] and row['secret']
    assert client.post(f'/api/connectors/{cid}/test').status_code==409
    assert not gateway.reserve(cid,'film','viewer')
    class Recovered:
        def __enter__(self):return self
        def __exit__(self,*args):return False
        def storages(self):return []
    monkeypatch.setattr(cloud,'Control',Recovered)
    monkeypatch.setattr(cloud,'snapshot',lambda rows:None)
    assert client.post(f'/api/connectors/{cid}/delete',json={'confirm':True}).status_code==200
    with db.tx() as c:
        row=c.execute('SELECT enabled,config,secret FROM connectors WHERE id=%s',(cid,)).fetchone()
        assert not row['enabled'] and row['config']['deleted'] and not row['config'].get('deleting') and not row['secret']
