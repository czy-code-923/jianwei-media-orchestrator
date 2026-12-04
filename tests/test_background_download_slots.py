import pytest
from psycopg.types.json import Jsonb
from orchestrator import db,replicas,gateway
from orchestrator.adapters import Deferred
from test_workflow import isolated
from test_sources_and_retention import source

def row(cid):
    with db.tx() as c:return c.execute('SELECT * FROM connectors WHERE id=%s',(cid,)).fetchone()

def test_background_copy_leaves_a_foreground_slot_and_shares_total_capacity():
    cid=source('openlist',play_max_concurrent=2,background_reserved_slots=1)
    with replicas.download_slot(row(cid)):
        with pytest.raises(Deferred):
            with replicas.download_slot(row(cid)):pass
        assert gateway.reserve(cid,'movie','a'*64)
        assert not gateway.reserve(cid,'another','b'*64)
    with db.tx() as c:assert c.execute("SELECT count(*) AS n FROM account_leases WHERE scope='download'").fetchone()['n']==0

def test_single_slot_and_dynamic_reduction_pause_background_without_losing_playback():
    cid=source('openlist',play_max_concurrent=1)
    with replicas.download_slot(row(cid)) as check:check()
    assert gateway.reserve(cid,'movie','a'*64)
    gateway.release(cid,'movie','a'*64)
    with db.tx() as c:c.execute('UPDATE connectors SET config=config||%s WHERE id=%s',(Jsonb({'play_max_concurrent':3}),cid))
    with replicas.download_slot(row(cid)) as check:
        check()
        assert gateway.reserve(cid,'active','c'*64)
        with db.tx() as c:c.execute('UPDATE connectors SET config=config||%s WHERE id=%s',(Jsonb({'play_max_concurrent':1}),cid))
        with pytest.raises(Deferred):check()

def test_same_viewer_replaces_only_unconfirmed_old_item_lease():
    cid=source('openlist',play_max_concurrent=1,play_max_starts=10)
    assert gateway.reserve(cid,'first','a'*64)
    assert gateway.reserve(cid,'second','a'*64)
    with db.tx() as c:
        assert c.execute('SELECT item_id FROM playback_leases').fetchone()['item_id']=='second'
        c.execute("UPDATE playback_leases SET state='playing'")
    assert not gateway.reserve(cid,'third','a'*64)
