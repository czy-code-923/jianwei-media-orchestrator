import time,uuid
from concurrent.futures import ThreadPoolExecutor
from threading import Barrier
from types import SimpleNamespace
from fastapi import HTTPException
from psycopg.types.json import Jsonb
from orchestrator import db,gateway,dynamic_mirrors,replicas
from orchestrator.adapters import VerifiedMediaURL
from test_workflow import isolated
from test_dec07_features import account,mapped

def setup(monkeypatch):
    a,b=account('A'),account('B')
    db.save_setting('gateway_policy',{'dynamic_enabled':True,'auto_targets':True})
    monkeypatch.setattr(gateway,'OpenList',lambda row:SimpleNamespace(link=lambda *a,**kw:VerifiedMediaURL('https://media.example.com/movie.mkv')))
    ids=[]
    for i in range(7):
        rid=mapped(a,'Movie'+str(i));ids.append(rid)
        with db.tx() as c:c.execute('UPDATE resources SET emby_item_id=%s,emby_source_id=%s WHERE id=%s',('film'+str(i),'v'+str(i),rid))
    return a,b,ids

def test_seven_simultaneous_different_titles_queue_exact_overflow_even_when_all_prechecks_saw_empty(monkeypatch):
    a,b,ids=setup(monkeypatch);barrier=Barrier(7);original=dynamic_mirrors.request
    def request(rows,viewer,urgent=False,client=None,**options):
        # Force the previously vulnerable interleaving: all 7 pre-checks run
        # before any serialized slot admission. Later retry checks run normally.
        if not getattr(__import__('threading').current_thread(),'checked',False):
            __import__('threading').current_thread().checked=True
            result=original(rows,viewer,client=client,**options);barrier.wait(timeout=10);return result
        return original(rows,viewer,urgent=urgent,client=client,**options)
    monkeypatch.setattr(dynamic_mirrors,'request',request)
    def start(i):
        try:gateway.choose('film'+str(i),'test','198.51.100.1',viewer='viewer'+str(i),media_source_id='v'+str(i));return i,200
        except HTTPException as e:return i,e.status_code
    with ThreadPoolExecutor(max_workers=7) as pool:result=list(pool.map(start,range(7)))
    assert sorted(status for _,status in result)==[200]*6+[429]
    overflow=next(i for i,status in result if status==429)
    with db.tx() as c:
        assert c.execute('SELECT count(*) AS n FROM playback_leases').fetchone()['n']==6
        assert c.execute('SELECT 1 FROM mirror_demands WHERE source_id=%s',(ids[overflow],)).fetchone()
        assert c.execute('SELECT count(*) AS n FROM replica_tasks').fetchone()['n']==0
        c.execute('DELETE FROM mirror_demands WHERE source_id<>%s',(ids[overflow],))
    assert dynamic_mirrors.one()
    with db.tx() as c:t=c.execute('SELECT * FROM replica_tasks').fetchone()
    assert t['source_id']==ids[overflow] and t['target_id']==b['id'] and t['context']['purpose']=='playback_pressure'
    monkeypatch.setattr(dynamic_mirrors,'request',original)
    # A new verified equivalent mapping makes retry immediately usable, without
    # changing the original STRM or moving six ongoing leases.
    copy=mapped(b,'Overflow')
    with db.tx() as c:c.execute('UPDATE resources SET emby_item_id=%s,emby_source_id=%s WHERE id=%s',('film'+str(overflow),'v'+str(overflow),copy))
    gateway.choose('film'+str(overflow),'test','198.51.100.1',viewer='viewer'+str(overflow),media_source_id='v'+str(overflow))
    with db.tx() as c:
        counts=c.execute('SELECT connector_id,count(*) AS n FROM playback_leases GROUP BY connector_id').fetchall()
    assert {r['connector_id']:r['n'] for r in counts}=={a['id']:6,b['id']:1}

def test_free_backup_is_used_before_waiting_for_primary_background(monkeypatch):
    a,b,ids=setup(monkeypatch)
    copy=mapped(b,'Backup')
    with db.tx() as c:
        c.execute("UPDATE resources SET emby_item_id='film0',emby_source_id='v0' WHERE id=%s",(copy,))
        c.execute("UPDATE connectors SET config=config||%s WHERE id=%s",(Jsonb({'weight':100,'play_max_concurrent':1,'playback_limit':1}),a['id']))
        c.execute("INSERT INTO account_leases(id,connector_id,scope,expires_at) VALUES(%s,%s,'download',now()+interval '1 minute')",(uuid.uuid4(),a['id']))
    start=time.monotonic();gateway.choose('film0','test','198.51.100.1',viewer='viewer',media_source_id='v0')
    assert time.monotonic()-start<2
    with db.tx() as c:assert c.execute('SELECT connector_id FROM playback_leases').fetchone()['connector_id']==b['id']

def test_playback_pressure_copy_runs_before_old_pool_work_without_extending_deadline(monkeypatch):
    a,b,ids=setup(monkeypatch)
    first=replicas.enqueue(ids[0],b['id'],3,dynamic=True,purpose='hot_pool')
    second=replicas.enqueue(ids[1],b['id'],1,dynamic=True,purpose='playback_pressure')
    seen=[]
    def step(t):
        seen.append(str(t['id']))
        with db.tx() as c:c.execute("UPDATE replica_tasks SET state='completed' WHERE id=%s",(t['id'],))
    monkeypatch.setattr(replicas,'step',step)
    replicas.one();assert seen==[second['id']]
    replicas.enqueue(ids[0],b['id'],1,dynamic=True,purpose='playback_pressure')
    with db.tx() as c:t=c.execute('SELECT * FROM replica_tasks WHERE id=%s',(uuid.UUID(first['id']),)).fetchone()
    assert t['context']['playback_priority'] and t['context']['retention_days']==3


def test_full_primary_waits_briefly_for_verified_mapping_without_copy_in_request(monkeypatch):
    a,b,ids=setup(monkeypatch)
    db.save_setting('gateway_policy',{'dynamic_enabled':True,'auto_targets':True,'pressure_ratio':.7,'spillover_wait_seconds':2})
    for i in range(6):assert gateway.reserve(a['id'],'other'+str(i),'occupied'+str(i))
    copied=__import__('threading').Event()
    def publish():
        time.sleep(.25)
        copy=mapped(b,'SoonReady')
        with db.tx() as c:c.execute("UPDATE resources SET emby_item_id='film6',emby_source_id='v6' WHERE id=%s",(copy,))
        copied.set()
    thread=__import__('threading').Thread(target=publish);thread.start()
    try:gateway.choose('film6','test','ip',viewer='sixth',media_source_id='v6')
    finally:thread.join(3)
    assert copied.is_set()
    with db.tx() as c:
        assert c.execute("SELECT connector_id FROM playback_leases WHERE viewer='sixth'").fetchone()['connector_id']==b['id']
        assert not c.execute('SELECT 1 FROM replica_tasks').fetchone()


def test_soft_watermark_starts_immediately_on_free_primary_while_copying_asynchronously(monkeypatch):
    a,b,ids=setup(monkeypatch)
    db.save_setting('gateway_policy',{'dynamic_enabled':True,'auto_targets':True,'pressure_ratio':.7,'spillover_wait_seconds':1})
    for i in range(5):assert gateway.reserve(a['id'],'other'+str(i),'occupied'+str(i))
    started=time.monotonic();gateway.choose('film6','test','ip',viewer='sixth',media_source_id='v6')
    assert time.monotonic()-started<1
    with db.tx() as c:
        assert c.execute("SELECT connector_id FROM playback_leases WHERE viewer='sixth'").fetchone()['connector_id']==a['id']
        assert c.execute('SELECT 1 FROM mirror_demands WHERE source_id=%s',(ids[6],)).fetchone()

def test_mapping_committed_after_last_wait_observation_is_used_before_terminal_429(monkeypatch):
    a,b,ids=setup(monkeypatch)
    for i in range(6):assert gateway.reserve(a['id'],'other'+str(i),'occupied'+str(i))
    calls=[]
    def commit(item,version,known):
        calls.append(item)
        rid=mapped(b,'JustCommitted')
        with db.tx() as c:c.execute("UPDATE resources SET emby_item_id='film6',emby_source_id='v6' WHERE id=%s",(rid,))
        return True
    monkeypatch.setattr(gateway,'new_ready_mapping',commit)
    gateway.choose('film6','test','ip',viewer='overflow',media_source_id='v6')
    assert calls==['film6']
    with db.tx() as c:assert c.execute("SELECT connector_id FROM playback_leases WHERE viewer='overflow'").fetchone()['connector_id']==b['id']

def test_ready_mapping_recheck_cannot_loop_or_exceed_full_account_capacity(monkeypatch):
    a,b,ids=setup(monkeypatch)
    for i in range(6):assert gateway.reserve(a['id'],'other'+str(i),'occupied'+str(i))
    calls=[];monkeypatch.setattr(gateway,'new_ready_mapping',lambda *args:calls.append(True) or True)
    with __import__('pytest').raises(HTTPException) as error:gateway.choose('film6','test','ip',viewer='overflow',media_source_id='v6')
    assert error.value.status_code==429 and len(calls)==1
