import uuid
import pytest
from psycopg.types.json import Jsonb
from orchestrator import db,primary_lifecycle,path_repair,config,feeds
from orchestrator.security import unseal
from test_workflow import isolated
from test_path_repair import fixture,SHA
from test_automation import resource,row


def test_recycled_native_file_is_never_relocated_as_root_media(tmp_path,monkeypatch):
    rid,task,account,mapping=fixture(tmp_path)
    with db.tx() as c:c.execute("UPDATE resources SET provider_file_id='12' WHERE id=%s",(rid,))
    class Cloud:
        addition={'root_folder_id':'0'}
        def __init__(self,*args):pass
        def request(self,method,path,**kw):
            assert path=='/files/get_info'
            return {'data':[{'fid':'12','aid':120,'cid':'0','n':'Series.S01E169.mkv','s':100,'sha':SHA}]}
    monkeypatch.setattr(feeds,'Share115',Cloud)
    assert path_repair.locate_native(task,row(rid),account) is None
    assert task['context']['provider_deleted']


def test_confirmed_primary_delete_withdraws_only_owned_copies_and_keeps_safe_plan(tmp_path):
    rid,task,account,mapping=fixture(tmp_path)
    db.save_setting('gateway_policy',{'primary_delete_cascade':True})
    copy=resource('/drive/replica.mkv',account=account['id'],mapped=True,labels={'owned_replica':True,'strm_anchor':str(rid)},sha=SHA)
    unrelated=resource('/drive/usercopy.mkv',account=account['id'],mapped=True,sha=SHA)
    tid=uuid.uuid4()
    with db.tx() as c:
        c.execute("INSERT INTO replica_tasks(id,source_id,target_id,state,context) VALUES(%s,%s,%s,'completed',%s)",(tid,rid,account['id'],Jsonb({'resource_id':str(copy)})))
        c.execute('UPDATE resources SET emby_item_id=%s,emby_source_id=%s WHERE id=%s',(row(rid)['emby_item_id'],row(rid)['emby_source_id'],copy))
    assert primary_lifecycle.confirmed_missing(row(rid))
    assert not row(copy)['available'] and row(unrelated)['available']
    with db.tx() as c:
        plans=c.execute('SELECT * FROM resource_deletions').fetchall()
        assert len(plans)==1
        plan=unseal(plans[0]['secret']);assert plan['absent_primary']==str(rid)
        assert {r['id'] for r in plan['resources']}=={str(rid),str(copy)}
        assert c.execute('SELECT count(*) AS n FROM resource_suppressions').fetchone()['n']==2
    assert primary_lifecycle.confirmed_missing(row(rid))
    with db.tx() as c:assert c.execute('SELECT count(*) AS n FROM resource_deletions').fetchone()['n']==1


def test_enabled_policy_does_not_delete_healthy_primary_or_deleted_replica(tmp_path):
    rid,task,account,mapping=fixture(tmp_path)
    db.save_setting('gateway_policy',{'primary_delete_cascade':True})
    with db.tx() as c:c.execute('UPDATE resources SET available=true WHERE id=%s',(rid,))
    assert not primary_lifecycle.confirmed_missing(row(rid))
    with db.tx() as c:c.execute('UPDATE resources SET available=false,labels=labels||%s WHERE id=%s',(Jsonb({'owned_replica':True}),rid))
    assert not primary_lifecycle.confirmed_missing(row(rid))
    with db.tx() as c:assert not c.execute('SELECT 1 FROM resource_deletions').fetchone()


def test_play_requests_only_enqueue_bounded_primary_check_no_cloud_calls(tmp_path,monkeypatch):
    rid,task,account,mapping=fixture(tmp_path)
    db.save_setting('gateway_policy',{'primary_delete_cascade':True,'primary_check_seconds':120})
    with db.tx() as c:c.execute('DELETE FROM resource_repairs')
    monkeypatch.setattr(feeds,'Share115',lambda *a:pytest.fail('must be asynchronous'))
    for _ in range(10):primary_lifecycle.touch([row(rid)])
    primary_lifecycle.watch();primary_lifecycle.watch()
    with db.tx() as c:
        assert c.execute('SELECT count(*) AS n FROM resource_repairs').fetchone()['n']==1
        assert c.execute("SELECT count(*) AS n FROM operation_leases WHERE owner='presence-check'").fetchone()['n']==1
