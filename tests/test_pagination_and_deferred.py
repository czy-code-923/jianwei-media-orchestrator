import uuid
import time,threading
from concurrent.futures import ThreadPoolExecutor
from psycopg.types.json import Jsonb
import pytest
from orchestrator import db,indexer,scan_schedule,workflow,recognition
from orchestrator.adapters import Deferred,account_slot
from orchestrator.task_priority import operation
from test_workflow import isolated,IDENT
from test_sources_and_retention import source


def cursor(cid):
    with db.tx() as c:
        return c.execute('SELECT * FROM index_cursors WHERE connector_id=%s AND path=%s',(cid,'/drive/Show')).fetchone()


def setup(monkeypatch):
    cid=uuid.UUID(source('openlist'))
    with db.tx() as c:
        c.execute('INSERT INTO index_cursors(connector_id,path) VALUES(%s,%s)',(cid,'/drive/Show'))
        account=c.execute('SELECT * FROM connectors WHERE id=%s',(cid,)).fetchone()
    monkeypatch.setattr(scan_schedule,'claim',lambda:(account,cursor(cid)))
    return cid


def test_112_files_lexical_second_page_discovers_88_through_99(monkeypatch):
    cid=setup(monkeypatch)
    names=sorted(f'Show.S01E{i:02d}.mkv' for i in range(1,113))
    calls=[]
    class Cloud:
        def __init__(self,*a):pass
        def list(self,path,page):
            calls.append(page)
            return {'total':112,'content':[{'name':name,'size':100} for name in names[(page-1)*100:page*100]]}
    monkeypatch.setattr(indexer,'OpenList',Cloud)
    assert indexer.one() and cursor(cid)['page']==2
    assert indexer.one() and cursor(cid)['page']==1
    with db.tx() as c:
        rows=c.execute('SELECT path,missing_since FROM resources').fetchall()
    assert calls==[1,2] and len(rows)==112 and all(not r['missing_since'] for r in rows)
    assert all(any(f'E{i:02d}.' in r['path'] for r in rows) for i in range(88,100))
    assert cursor(cid)['scan_state']=={}


@pytest.mark.parametrize('mode',['repeated','changed','truncated','legacy'])
def test_incomplete_snapshot_observes_additions_but_never_marks_missing(monkeypatch,mode):
    cid=setup(monkeypatch)
    with db.tx() as c:
        c.execute("INSERT INTO resources(id,connector_id,path,size,asset_key,last_seen_at) VALUES(%s,%s,'/drive/Show/old.mkv',100,'old',now()-interval '1 day')",(uuid.uuid4(),cid))
    class Cloud:
        def __init__(self,*a):pass
        def list(self,path,page):
            names=[f'E{i:03d}.mkv' for i in range(1,101)] if page==1 or mode=='repeated' else ['new.mkv']
            return {'total':113 if page==2 and mode=='changed' else 112,'content':[{'name':n,'size':100} for n in names]}
    monkeypatch.setattr(indexer,'OpenList',Cloud)
    assert indexer.one()
    if mode=='legacy':
        with db.tx() as c:c.execute("UPDATE index_cursors SET scan_state='{}'")
    assert indexer.one()
    assert cursor(cid)['page']==1 and cursor(cid)['last_error']
    with db.tx() as c:assert not c.execute("SELECT missing_since FROM resources WHERE asset_key='old'").fetchone()['missing_since']


def test_empty_nonzero_total_is_not_a_complete_snapshot(monkeypatch):
    cid=setup(monkeypatch)
    class Cloud:
        def __init__(self,*a):pass
        def list(self,*a):return {'total':112,'content':[]}
    monkeypatch.setattr(indexer,'OpenList',Cloud)
    assert indexer.one()
    assert cursor(cid)['failures']==1 and cursor(cid)['last_success'] is None and cursor(cid)['page']==1


def test_continuation_pages_precede_starting_unrelated_directories():
    cid=source('openlist')
    with db.tx() as c:
        c.execute("INSERT INTO index_cursors(connector_id,path,page,next_run) VALUES(%s,'/drive/Show',2,now()-interval '1 minute')",(cid,))
        c.execute("INSERT INTO index_cursors(connector_id,path,next_run) VALUES(%s,'/drive/Old',now()-interval '2 days')",(cid,))
    assert scan_schedule.claim()[1]['path']=='/drive/Show'


def test_blocked_account_does_not_spend_hourly_scan_budget():
    cid=source('openlist')
    with db.tx() as c:c.execute("INSERT INTO account_waiters VALUES(%s,%s,now()+interval '1 minute')",(uuid.uuid4(),cid))
    assert scan_schedule.claim() is None and not db.setting('scan_account_budget')
    with db.tx() as c:c.execute('DELETE FROM account_waiters')
    assert scan_schedule.claim()


def test_manual_deferral_releases_waiter_and_automation_resumes():
    cid=source('openlist')
    with db.tx() as c:a=c.execute('SELECT * FROM connectors WHERE id=%s',(cid,)).fetchone()
    with operation():
        with pytest.raises(Deferred):
            with account_slot(a):
                with pytest.raises(Deferred):
                    with operation(False),account_slot(a):pass
                raise Deferred('temporary capacity wait',retry_after=10)
    with db.tx() as c:
        assert not c.execute('SELECT 1 FROM account_task_waiters').fetchone()
        assert not c.execute('SELECT 1 FROM account_leases').fetchone()
        c.execute('UPDATE connectors SET next_allowed=now()')
    with account_slot(a):pass


def test_scheduled_job_deferral_retries_without_failure_or_pause(monkeypatch):
    db.save_setting('system',{'paused':False})
    job=workflow.create_job('automatic',IDENT)
    monkeypatch.setattr(workflow,'step',lambda job:(_ for _ in ()).throw(Deferred('账号并发已满',retry_after=20)))
    assert workflow.work_once('fixture')
    with db.tx() as c:
        row=c.execute('SELECT *,next_run>now() AS retry_scheduled FROM jobs WHERE id=%s',(job['id'],)).fetchone()
        assert row['attempt']==0 and row['state']=='searching' and row['retry_scheduled'] and row['lease_owner'] is None
        assert not db.system()['paused']
        c.execute('UPDATE jobs SET next_run=now() WHERE id=%s',(job['id'],))
    monkeypatch.setattr(workflow,'step',lambda job:workflow.transition(job,'completed',100))
    assert workflow.work_once('fixture')
    with db.tx() as c:assert c.execute('SELECT state FROM jobs WHERE id=%s',(job['id'],)).fetchone()['state']=='completed'


def test_scan_fair_turn_does_not_leak_or_increase_api_concurrency():
    cid=source('openlist',interval_seconds=1)
    with db.tx() as c:a=c.execute('SELECT * FROM connectors WHERE id=%s',(cid,)).fetchone()
    def bulk():
        with operation(),account_slot(a):return True
    with ThreadPoolExecutor(max_workers=1) as pool:
        with scan_schedule.page_turn(a):
            with pytest.raises(Deferred,match='目录分页'):pool.submit(bulk).result(timeout=3)
            with account_slot(a):
                with db.tx() as c:assert c.execute("SELECT count(*) AS n FROM account_leases WHERE scope IN ('api','link')").fetchone()['n']==1
        with db.tx() as c:
            assert not c.execute("SELECT 1 FROM account_leases WHERE scope='scan-priority'").fetchone()
            assert not c.execute('SELECT 1 FROM account_task_waiters').fetchone()
            c.execute('UPDATE connectors SET next_allowed=now()')
        assert pool.submit(bulk).result(timeout=3)


def test_scan_waits_for_inflight_call_but_playback_bypasses_fair_turn():
    cid=source('openlist',interval_seconds=1);started=threading.Event()
    with db.tx() as c:a=c.execute('SELECT * FROM connectors WHERE id=%s',(cid,)).fetchone()
    def background():
        with account_slot(a):started.set();time.sleep(.2)
    with ThreadPoolExecutor(max_workers=1) as pool:
        first=pool.submit(background);assert started.wait(timeout=2)
        with scan_schedule.page_turn(a):
            with account_slot(a):
                with db.tx() as c:assert c.execute("SELECT count(*) AS n FROM account_leases WHERE scope='api'").fetchone()['n']==1
        first.result(timeout=3)
        with db.tx() as c:c.execute('UPDATE connectors SET next_allowed=now()')
        def play():
            with account_slot(a,'link'):return True
        with scan_schedule.page_turn(a):assert pool.submit(play).result(timeout=3)
