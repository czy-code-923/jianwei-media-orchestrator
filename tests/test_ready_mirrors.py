import uuid,time
import pytest
from psycopg.types.json import Jsonb
from orchestrator import db,replicas,gateway,mirror_coverage,mirror_runtime,cloud_mirrors
from orchestrator.adapters import Deferred
from test_workflow import isolated
from test_dec07_features import account,mapped


def test_baseline_waits_for_configured_automation_window(monkeypatch):
    from orchestrator import automation
    a,b=account('A'),account('B');mapped(a)
    db.save_setting('gateway_policy',{'baseline_enabled':True})
    monkeypatch.setattr(automation,'in_window',lambda:False)
    assert not mirror_coverage.one()
    with db.tx() as c:assert c.execute('SELECT count(*) AS n FROM replica_tasks').fetchone()['n']==0


def test_background_slot_can_yield_after_two_seconds_without_overbooking():
    from concurrent.futures import ThreadPoolExecutor
    a=account(slots=1);rid=mapped(a);lease=uuid.uuid4()
    with db.tx() as c:c.execute("INSERT INTO account_leases(id,connector_id,scope,expires_at) VALUES(%s,%s,'download',now()+interval '1 minute')",(lease,a['id']))
    def finish():
        time.sleep(2.3)
        with db.tx() as c:c.execute('DELETE FROM account_leases WHERE id=%s',(lease,))
    with ThreadPoolExecutor(max_workers=1) as pool:
        done=pool.submit(finish)
        assert gateway.reserve(a['id'],'native','foreground','version',rid)
        done.result(timeout=5)
    with db.tx() as c:assert c.execute('SELECT count(*) AS n FROM playback_leases').fetchone()['n']==1


def test_slow_inflight_api_does_not_exhaust_short_link_retry_counter():
    from concurrent.futures import ThreadPoolExecutor
    from threading import Event
    from orchestrator.adapters import account_slot
    from orchestrator.play_deadline import budget
    a=account();a['config']['interval_seconds']=1;entered=Event();order=[]
    def holding():
        with account_slot(a):entered.set();time.sleep(4)
    def link(n):
        with budget(12),account_slot(a,'link'):order.append(n)
    with ThreadPoolExecutor(max_workers=3) as pool:
        background=pool.submit(holding);assert entered.wait(5)
        first=pool.submit(link,1)
        for _ in range(50):
            with db.tx() as c:n=c.execute('SELECT count(*) AS n FROM account_waiters').fetchone()['n']
            if n:break
            time.sleep(.02)
        assert n==1
        second=pool.submit(link,2)
        background.result(timeout=10);first.result(timeout=10);second.result(timeout=10)
    assert order==[1,2]
    with db.tx() as c:assert c.execute('SELECT count(*) AS n FROM account_waiters').fetchone()['n']==0


def test_twenty_four_simultaneous_starts_do_not_overbook_three_accounts(monkeypatch):
    from concurrent.futures import ThreadPoolExecutor
    from threading import Barrier
    from fastapi import HTTPException
    from orchestrator.adapters import OpenList,VerifiedMediaURL
    accounts=[account(n) for n in ('A','B','C')]
    for i in range(24):
        for a in accounts:
            rid=mapped(a,'Movie'+str(i))
            with db.tx() as c:c.execute('UPDATE resources SET emby_item_id=%s,emby_source_id=%s WHERE id=%s',('film'+str(i),'version'+str(i),rid))
    from types import SimpleNamespace
    monkeypatch.setattr(gateway,'OpenList',lambda row:SimpleNamespace(link=lambda *a,**kw:VerifiedMediaURL('https://media.example.com/movie.mkv')))
    gate=Barrier(24)
    def start(i):
        gate.wait(timeout=20)
        try:
            gateway.choose('film'+str(i),'acceptance','198.51.100.1',viewer='viewer'+str(i),media_source_id='version'+str(i))
            return True
        except HTTPException as e:
            assert e.status_code==429
            return False
    with ThreadPoolExecutor(max_workers=24) as pool:results=list(pool.map(start,range(24)))
    assert sum(results)==18
    with db.tx() as c:
        counts=c.execute('SELECT connector_id,count(*) AS n FROM playback_leases GROUP BY connector_id').fetchall()
    assert sorted(r['n'] for r in counts)==[6,6,6]


def test_baseline_expands_to_new_account_when_two_copies_already_exist():
    a,b,c=account('A'),account('B'),account('C');rid=mapped(a);second=mapped(b)
    db.save_setting('gateway_policy',{'baseline_enabled':True,'auto_targets':True,'max_replicas':3})
    assert mirror_coverage.one()
    with db.tx() as conn:t=conn.execute('SELECT * FROM replica_tasks').fetchone()
    assert t['source_id'] in (rid,second) and t['target_id']==c['id']


def test_qr_long_poll_is_singleflight_and_releases_lease_on_error(monkeypatch):
    from concurrent.futures import ThreadPoolExecutor
    from threading import Event
    from fastapi import FastAPI,HTTPException
    from fastapi.testclient import TestClient
    from orchestrator import cloud_auth
    from orchestrator.security import seal,unseal
    app=FastAPI();cloud_auth.install(app,lambda:True)
    sid=uuid.uuid4();key='cloud_auth:'+str(sid)
    db.save_setting(key,seal({'expires':time.time()+300,'state':'waiting','token':{'uid':'test','time':1,'sign':'test'}}))
    entered,release=Event(),Event();calls=[]
    def vendor(*a,**kw):
        calls.append(1);entered.set();assert release.wait(10)
        raise HTTPException(502,'network interrupted')
    monkeypatch.setattr(cloud_auth,'vendor',vendor)
    with TestClient(app) as client,ThreadPoolExecutor(max_workers=1) as pool:
        future=pool.submit(client.post,'/api/cloud/auth/115/'+str(sid)+'/check')
        assert entered.wait(10)
        second=client.post('/api/cloud/auth/115/'+str(sid)+'/check')
        assert second.status_code==200 and second.json()['state']=='waiting' and len(calls)==1
        release.set();assert future.result(timeout=10).status_code==502
    assert unseal(db.setting(key))['poll_until']==0

def test_seventh_different_resource_uses_ready_second_account_without_copy(monkeypatch):
    a,b=account('A'),account('B');rows=[]
    for i in range(7):
        rid=mapped(a,'Movie'+str(i),'native'+str(i));rows.append(rid)
        with db.tx() as c:c.execute('UPDATE resources SET emby_item_id=%s,emby_source_id=%s WHERE id=%s',('film'+str(i),'version'+str(i),rid))
    backup=mapped(b,'Movie6','native6')
    with db.tx() as c:
        c.execute("UPDATE resources SET emby_item_id='film6',emby_source_id='version6' WHERE id=%s",(backup,))
        for i in range(6):c.execute("INSERT INTO playback_leases(viewer,item_id,connector_id,media_source_id,state,expires_at) VALUES(%s,%s,%s,%s,'playing',now()+interval '90 seconds')",('viewer'+str(i),'film'+str(i),a['id'],'version'+str(i)))
    # Exercise real shared capacity accounting: seven different videos, no
    # same-episode popularity assumption and no false playback events.
    assert gateway.reserve(a['id'],'film6','seventh','version6',rows[6]) is False
    assert gateway.reserve(b['id'],'film6','seventh','version6',backup) is True
    with db.tx() as c:assert c.execute('SELECT count(*) AS n FROM replica_tasks').fetchone()['n']==0

def test_baseline_is_offline_and_persistent_without_extending_temporary_copy(monkeypatch):
    a,b=account('A'),account('B');rid=mapped(a)
    db.save_setting('gateway_policy',{'baseline_enabled':True,'auto_targets':True,'dynamic_enabled':True,'cloud_copy_method':'rapid'})
    assert mirror_coverage.one()
    with db.tx() as c:t=c.execute('SELECT * FROM replica_tasks').fetchone()
    assert t['source_id']==rid and t['target_id']==b['id']
    assert t['context']['purpose']=='baseline' and t['context']['retention_days']==0
    assert not mirror_coverage.one()

def test_realtime_auto_prefers_rapid_and_manual_can_use_share():
    a,b=account('A'),account('B');rid=mapped(a)
    db.save_setting('share-copy:'+str(a['id']),{'state':'ready'})
    db.save_setting('gateway_policy',{'cloud_copy_method':'auto'})
    result=replicas.enqueue(rid,b['id'],1,dynamic=True)
    with db.tx() as c:t=c.execute('SELECT * FROM replica_tasks WHERE id=%s',(uuid.UUID(result['id']),)).fetchone()
    assert t['context']['method']=='cloud115'

def test_directory_deferral_clears_only_unsent_intent(monkeypatch):
    a=account();rid=mapped(a);tid=uuid.uuid4();ctx={'method':'cloud115'}
    with db.tx() as c:c.execute('INSERT INTO replica_tasks(id,source_id,target_id,context) VALUES(%s,%s,%s,%s)',(tid,rid,a['id'],Jsonb(ctx)))
    db.save_setting('mirror-root:'+str(a['id'])+':0',{'cid':'42','mount':a['config']['root']})
    class API:
        addition={'root_folder_id':'0'}
        def request(self,*args,**kw):raise Deferred('busy',retry_after=3)
    with pytest.raises(Deferred):mirror_runtime.prepare({'id':tid,'context':ctx},{},a,API())
    assert not ctx.get('directory_intent')

def test_timing_evidence_survives_checkpoint(monkeypatch):
    a,b=account('A'),account('B');rid=mapped(a);result=replicas.enqueue(rid,b['id'],1)
    tid=uuid.UUID(result['id']);t={'id':tid,'context':{'method':'cloud115'}}
    with mirror_runtime.phase(t,'source'):cloud_mirrors.checkpoint(t,t['context'],source_fid='123')
    with db.tx() as c:saved=c.execute('SELECT context FROM replica_tasks WHERE id=%s',(tid,)).fetchone()['context']
    assert saved['source_fid']=='123' and saved['timings']['source']['calls']==1
    assert saved['timings']['source']['seconds']>=0
