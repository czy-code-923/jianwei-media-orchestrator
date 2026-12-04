import concurrent.futures,threading,time,uuid
import pytest
from psycopg.types.json import Jsonb
from orchestrator import db,gateway,replicas,play_capacity,link_flight
from orchestrator.adapters import Deferred
from test_workflow import isolated
from test_sources_and_retention import source
from test_automation import resource

def account(cid):
    with db.tx() as c:return c.execute('SELECT * FROM connectors WHERE id=%s',(cid,)).fetchone()

def test_idle_single_slot_is_lent_then_yielded_before_foreground_admission():
    cid=source('openlist',play_max_concurrent=1,background_reserved_slots=1)
    started=threading.Event();yielded=threading.Event();peak=[]
    def copy():
        with replicas.download_slot(account(cid)) as check:
            started.set()
            while True:
                with db.tx() as c:
                    use=play_capacity.usage(c,cid);peak.append(use['playing']+use['background'])
                try:check()
                except Deferred:yielded.set();return
                time.sleep(.03)
    with concurrent.futures.ThreadPoolExecutor(1) as pool:
        future=pool.submit(copy);assert started.wait(3)
        assert gateway.reserve(cid,'episode','a'*64)
        future.result(timeout=3)
    assert yielded.is_set() and max(peak)<=1
    with db.tx() as c:
        used=play_capacity.usage(c,cid);assert used['playing']==1 and used['background']==0
        assert not c.execute('SELECT 1 FROM playback_demands WHERE expires_at>now()').fetchone()

def test_no_fixed_split_and_lower_limit_never_discards_existing_playback():
    cid=source('openlist',play_max_concurrent=3,background_limit=2)
    assert all(gateway.reserve(cid,'episode',str(n)*64) for n in range(3))
    assert not gateway.reserve(cid,'episode','x'*64)
    with db.tx() as c:c.execute('UPDATE connectors SET config=config||%s WHERE id=%s',(Jsonb({'play_max_concurrent':1}),cid))
    assert not gateway.reserve(cid,'new','z'*64)
    with db.tx() as c:assert c.execute('SELECT count(*) AS n FROM playback_leases').fetchone()['n']==3

def test_singleflight_more_waiters_than_db_pool_still_builds_only_once():
    cid=source('openlist');barrier=threading.Barrier(16);count=0;lock=threading.Lock()
    def build():
        nonlocal count
        with lock:count+=1
        time.sleep(.25)
        with db.tx() as c:assert c.execute('SELECT 1 AS n').fetchone()['n']==1
        return {'url':'https://example.com/original.mp4'}
    def call(_):
        barrier.wait(timeout=5)
        return link_flight.get('same-signed-url',cid,1,60,build)[0]
    with concurrent.futures.ThreadPoolExecutor(16) as pool:results=list(pool.map(call,range(16)))
    assert count==1 and len(results)==16 and all(x['url'].endswith('original.mp4') for x in results)
    with db.tx() as c:assert not c.execute("SELECT 1 FROM operation_leases WHERE key LIKE 'link:%%'").fetchone()

def test_expired_owner_cannot_commit_over_a_new_link_owner():
    cid=source('openlist')
    def slow():
        with db.tx() as c:c.execute("UPDATE operation_leases SET owner='replacement' WHERE key='link:fenced'")
        return {'url':'https://example.com/stale.mp4'}
    with pytest.raises(link_flight.LinkWait):link_flight.get('fenced',cid,1,60,slow)
    with db.tx() as c:
        assert not c.execute('SELECT 1 FROM link_cache').fetchone()
        assert c.execute("SELECT owner FROM operation_leases WHERE key='link:fenced'").fetchone()['owner']=='replacement'

def test_new_viewer_gets_separate_cache_and_mapping_changes_invalidate_it(monkeypatch):
    cid=source('openlist',root='/drive',redirect_compatible=True,play_max_concurrent=5)
    rid=resource('/drive/original.mp4',account=cid,mapped=True);calls=[]
    class Cloud:
        def __init__(self,*a):pass
        def link(self,path,ua,**kw):calls.append((path,ua));return 'https://example.com'+path
    monkeypatch.setattr(gateway,'OpenList',Cloud);monkeypatch.setattr(gateway,'verified_direct_url',lambda url,ua:url)
    first=gateway.choose('native','same-player','ip','a'*64)
    assert gateway.choose('native','same-player','ip','a'*64)==first and len(calls)==1
    assert gateway.choose('native','same-player','ip','b'*64)==first and len(calls)==2
    with db.tx() as c:c.execute("UPDATE resources SET path='/drive/moved.mp4',mapping_version=mapping_version+1 WHERE id=%s",(rid,))
    assert gateway.choose('native','same-player','ip','a'*64).endswith('moved.mp4') and len(calls)==3
    with db.tx() as c:c.execute('UPDATE connectors SET enabled=false WHERE id=%s',(cid,))
    with pytest.raises(Exception) as e:gateway.choose('native','same-player','ip','a'*64)
    assert e.value.status_code==404 and len(calls)==3

def test_slow_background_read_keeps_checkpoint_without_exhausting_failure_budget(monkeypatch):
    import httpx
    cid=source('openlist');target=source('openlist');rid=resource('/drive/original.mp4',account=cid,mapped=True);tid=uuid.uuid4()
    with db.tx() as c:c.execute("INSERT INTO replica_tasks(id,source_id,target_id,state,attempts,context) VALUES(%s,%s,%s,'downloading',7,%s)",(tid,rid,target,Jsonb({'offset':123})))
    def slow(task):raise httpx.ReadTimeout('isolated slow source')
    monkeypatch.setattr(replicas,'step',slow)
    assert replicas.one()
    with db.tx() as c:
        row=c.execute('SELECT * FROM replica_tasks WHERE id=%s',(tid,)).fetchone()
        assert row['state']=='downloading' and row['attempts']==7 and row['context']['offset']==123 and row['lease_until'] is None
