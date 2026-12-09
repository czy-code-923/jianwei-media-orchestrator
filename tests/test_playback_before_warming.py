import pytest
import threading,time,uuid
from fastapi import HTTPException
from psycopg.types.json import Jsonb
from orchestrator import db,gateway,dynamic_mirrors,play_capacity,adapters
from test_workflow import isolated
from test_dec07_features import account,mapped


def prepare(monkeypatch,playing=5):
    a=account('A');rid=mapped(a)
    with db.tx() as c:
        c.execute("UPDATE connectors SET config=config||%s WHERE id=%s",(Jsonb({'play_max_concurrent':6,'play_max_starts':100}),a['id']))
    db.save_setting('gateway_policy',{'dynamic_enabled':True,'pressure_ratio':.7,'spillover_wait_seconds':0})
    original=play_capacity.usage
    monkeypatch.setattr(play_capacity,'usage',lambda c,cid:original(c,cid)|{'playing':playing})
    monkeypatch.setattr(gateway,'endpoint',lambda *a:None)
    calls=[]
    class Cloud:
        def __init__(self,*a):pass
        def link(self,path,ua,priority=False):
            with db.tx() as c:assert not c.execute('SELECT 1 FROM mirror_demands').fetchone(), 'Copy must not contend with the primary API call'
            calls.append(path)
            with db.tx() as c:size=c.execute('SELECT size FROM resources WHERE id=%s',(rid,)).fetchone()['size']
            return adapters.VerifiedMediaURL('https://cdn.example.test/video',size,ua)
    monkeypatch.setattr(gateway,'OpenList',Cloud)
    return a,rid,calls


def test_free_origin_finishes_link_before_publishing_background_copy(monkeypatch):
    a,rid,calls=prepare(monkeypatch)
    result=gateway.choose('native','ua','ip','viewer',media_source_id='version',delivery=True)
    assert result['mode']=='redirect' and len(calls)==1
    with db.tx() as c:
        row=c.execute('SELECT * FROM mirror_demands').fetchone()
        assert row['source_id']==rid and row['reason']=='account_pressure'
    gateway.choose('native','ua','ip','viewer',media_source_id='version',delivery=True)
    with db.tx() as c:assert c.execute('SELECT expires_at FROM mirror_demands').fetchone()['expires_at']==row['expires_at']
    assert len(calls)==1


def test_optional_warming_failure_keeps_valid_primary_url_and_lease(monkeypatch):
    a,rid,calls=prepare(monkeypatch)
    original=dynamic_mirrors.request
    def request(*args,**kw):
        if kw.get('after_admission'):raise RuntimeError('Planning storage temporarily unavailable')
        return original(*args,**kw)
    monkeypatch.setattr(dynamic_mirrors,'request',request)
    assert gateway.choose('native','ua','ip','viewer',media_source_id='version',delivery=True)['mode']=='redirect'
    with db.tx() as c:
        assert c.execute('SELECT 1 FROM playback_leases WHERE viewer=%s',('viewer',)).fetchone()
        assert c.execute("SELECT 1 FROM audit WHERE category='mirror_wait'").fetchone()


def test_full_origin_publishes_urgent_demand_before_waiting(monkeypatch):
    a,rid,calls=prepare(monkeypatch,6)
    with pytest.raises(HTTPException) as error:gateway.choose('native','ua','ip','viewer',media_source_id='version',delivery=True)
    assert error.value.status_code==429 and not calls
    with db.tx() as c:assert c.execute('SELECT reason FROM mirror_demands').fetchone()['reason']=='playback_overflow'


def test_five_viewers_and_one_background_reader_yield_before_copy_wait(monkeypatch):
    a,rid,calls=prepare(monkeypatch)
    lease=uuid.uuid4();errors=[]
    with db.tx() as c:
        for i in range(5):c.execute("INSERT INTO playback_leases(viewer,item_id,connector_id,expires_at) VALUES(%s,'other',%s,now()+interval '1 minute')",(str(i),a['id']))
        c.execute("INSERT INTO account_leases(id,connector_id,scope,expires_at) VALUES(%s,%s,'download',now()+interval '1 minute')",(lease,a['id']))
    def close_reader():
        for _ in range(100):
            with db.tx() as c:
                demand=c.execute('SELECT 1 FROM playback_demands WHERE connector_id=%s',(a['id'],)).fetchone()
                if demand:
                    c.execute('DELETE FROM account_leases WHERE id=%s',(lease,));return
            time.sleep(.02)
        errors.append('Origin reserve never asked the background reader to yield')
    t=threading.Thread(target=close_reader);t.start();began=time.monotonic()
    try:result=gateway.choose('native','ua','ip','viewer',media_source_id='version',delivery=True)
    finally:t.join(timeout=3)
    assert not errors and result['mode']=='redirect' and time.monotonic()-began<3
    with db.tx() as c:assert c.execute('SELECT count(*) AS n FROM playback_leases').fetchone()['n']==6
