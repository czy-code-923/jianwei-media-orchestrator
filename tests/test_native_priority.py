import uuid
import pytest
from orchestrator import adapters,mirror_runtime,replicas,db,workflow,queue_service,play_capacity
from test_workflow import isolated,IDENT
from test_dec07_features import account,mapped

def test_pending_native_copy_yields_to_actual_link_but_precedes_bulk_manual():
    a=account();task={'id':uuid.uuid4()};ids=mirror_runtime.reserve_priority(task,[a['id']])
    from orchestrator.task_priority import manual
    token=manual.set(True)
    try:
        with pytest.raises(adapters.Deferred,match='播放分流'):
            with adapters.account_slot(a):pytest.fail('Manual bulk must not take the next native spillover API turn')
        with adapters.account_slot(a,'link'):pass
        with db.tx() as c:assert play_capacity.usage(c,a['id'])['background']==0
    finally:manual.reset(token);mirror_runtime.release_priority(ids)

def test_expired_priority_does_not_block_later_background_work():
    a=account();ids=mirror_runtime.reserve_priority({'id':uuid.uuid4()},[a['id']])
    with db.tx() as c:c.execute("UPDATE account_leases SET expires_at=now()-interval '1 second' WHERE id=ANY(%s)",(ids,))
    with adapters.account_slot(a):pass
    mirror_runtime.release_priority(ids)

def test_native_task_releases_priority_on_failure_and_preserves_context(monkeypatch):
    a,b=account('A'),account('B');rid=mapped(a)
    result=replicas.enqueue(rid,b['id'],1,dynamic=True,purpose='playback_pressure');seen=[]
    def fail(task):
        assert mirror_runtime.urgent.get()
        with db.tx() as c:seen.append(c.execute("SELECT count(*) AS n FROM account_leases WHERE scope='mirror-priority' AND expires_at>now()").fetchone()['n'])
        raise adapters.Deferred('temporary pacing',retry_after=2)
    monkeypatch.setattr(replicas,'step',fail)
    assert replicas.one() and seen==[2] and not mirror_runtime.urgent.get()
    with db.tx() as c:
        assert c.execute("SELECT count(*) AS n FROM account_leases WHERE scope='mirror-priority'").fetchone()['n']==0
        task=c.execute('SELECT * FROM replica_tasks WHERE id=%s',(uuid.UUID(result['id']),)).fetchone()
        assert not task['lease_until'] and task['attempts']==0 and task['state']=='queued'

def test_activity_reports_claimed_jobs_not_idle_polling_threads():
    workflow.create_job('queued',IDENT)
    assert queue_service.business_activity()=={'workflow_concurrency':0,'recognition_concurrency':0,'transfer_concurrency':0}
    workflow.claim('fixture')
    assert queue_service.business_activity()=={'workflow_concurrency':1,'recognition_concurrency':0,'transfer_concurrency':0}

def test_background_hot_copy_yields_after_checkpoint_when_playback_demands_arrive(monkeypatch):
    a,b=account('A'),account('B');rid=mapped(a)
    result=replicas.enqueue(rid,b['id'],1,purpose='hot_pool');calls=[]
    def stage(task):
        calls.append(task['id']);replicas.update(task,'cloud_copying',task['context'],0)
        with db.tx() as c:c.execute("INSERT INTO mirror_demands(source_id,reason,expires_at) VALUES(%s,'playback_overflow',now()+interval '1 minute')",(rid,))
    monkeypatch.setattr(replicas,'step',stage)
    assert replicas.one() and calls==[uuid.UUID(result['id'])]
    with db.tx() as c:
        task=c.execute('SELECT * FROM replica_tasks WHERE id=%s',(uuid.UUID(result['id']),)).fetchone()
        assert task['state']=='cloud_copying' and not task['lease_until']
