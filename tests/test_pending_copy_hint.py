import time
from psycopg.types.json import Jsonb
from orchestrator import db,gateway,replicas
from test_workflow import isolated
from test_dec07_features import account,mapped


def test_pending_hint_requires_exact_media_current_native_task_and_free_healthy_target():
    a,b=account('A'),account('B');rid=mapped(a);other=mapped(a,'other')
    result=replicas.enqueue(rid,b['id'],1,dynamic=True,purpose='playback_pressure')
    with db.tx() as c:c.execute('UPDATE replica_tasks SET context=context||%s WHERE id=%s',(Jsonb({'playback_priority_at':int(time.time())}),result['id']))
    assert gateway.pending_native_copy([rid]) and not gateway.pending_native_copy([other])
    for patch in [{'playback_enabled':False},{'receive_mirror':False}]:
        with db.tx() as c:c.execute('UPDATE connectors SET config=config||%s WHERE id=%s',(Jsonb(patch),b['id']))
        assert not gateway.pending_native_copy([rid])
        with db.tx() as c:c.execute('UPDATE connectors SET config=config||%s WHERE id=%s',(Jsonb({k:True for k in patch}),b['id']))
    with db.tx() as c:c.execute("UPDATE replica_tasks SET next_run=now()+interval '2 minutes' WHERE id=%s",(result['id'],))
    assert not gateway.pending_native_copy([rid])
    with db.tx() as c:c.execute("UPDATE replica_tasks SET next_run=now(),context=context||'{\"method\":\"server\"}' WHERE id=%s",(result['id'],))
    assert not gateway.pending_native_copy([rid])


def test_full_or_provider_backoff_does_not_request_a_transparent_retry(monkeypatch):
    a,b=account('A'),account('B');rid=mapped(a);result=replicas.enqueue(rid,b['id'],1,dynamic=True,purpose='playback_pressure')
    with db.tx() as c:c.execute('UPDATE replica_tasks SET context=context||%s WHERE id=%s',(Jsonb({'playback_priority_at':int(time.time())}),result['id']))
    monkeypatch.setattr(gateway.play_capacity,'usage',lambda *a:{'playing':6,'background':0})
    assert not gateway.pending_native_copy([rid])
    monkeypatch.setattr(gateway.play_capacity,'usage',lambda *a:{'playing':0,'background':0})
    with db.tx() as c:c.execute('UPDATE connectors SET health=%s WHERE id=%s',(Jsonb({'direct_backoff_until':time.time()+120}),b['id']))
    assert not gateway.pending_native_copy([rid])
