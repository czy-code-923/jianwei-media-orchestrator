import time,uuid
import httpx,pytest
from contextlib import nullcontext,contextmanager
from test_workflow import isolated
from test_dec07_features import account,mapped
from orchestrator import db,mirror_directories as pool,replicas,feeds,mirror_runtime
from orchestrator.security import seal,unseal
from orchestrator.adapters import Deferred,UpstreamError


def test_pool_handoff_is_one_owner_and_keeps_original_empty_proof_age():
    a=account('A');name=str(uuid.uuid4());created=time.time()-60
    db.save_setting(pool.key(a),seal({'items':[{'name':name,'cid':'123','mount':'/A','at':created}]}))
    with db.tx() as c:chosen=pool.take(c,a,uuid.uuid4())
    assert chosen['directory_name']==name and chosen['fresh_directory_at']==created
    with db.tx() as c:assert pool.take(c,a,uuid.uuid4())=={}
    assert pool.folder({'id':uuid.uuid4(),'context':chosen},a)=='/A/见微副本/'+name
    with pytest.raises(ValueError):pool.folder({'id':uuid.uuid4(),'context':{'directory_name':'../../outside'}},a)


def test_newest_empty_proof_is_consumed_without_refreshing_its_timestamp():
    a=account('A');old,new=str(uuid.uuid4()),str(uuid.uuid4());now=time.time()
    db.save_setting(pool.key(a),seal({'items':[{'name':old,'cid':'123','mount':'/A','at':now-120},{'name':new,'cid':'124','mount':'/A','at':now-2}]}))
    with db.tx() as c:chosen=pool.take(c,a,uuid.uuid4())
    assert chosen['directory_name']==new and chosen['fresh_directory_at']==now-2
    assert unseal(db.setting(pool.key(a)))['items'][0]['name']==old


def test_only_empty_directories_are_prepared_and_account_target_is_bounded(monkeypatch):
    a=account('A');db.save_setting('gateway_policy',{'dynamic_enabled':True})
    db.save_setting('mirror-root:'+str(a['id'])+':0',{'cid':'9','mount':'/A'});calls=[]
    class API:
        addition={}
        def __init__(self,row):pass
        def request(self,method,path,**kwargs):calls.append((method,path,kwargs));return {'cid':'123'}
    monkeypatch.setattr(feeds,'Share115',API)
    assert pool.one()
    assert len(calls)==1 and calls[0][1]=='/files/add'
    assert calls[0][2]['data']['pid']=='9'
    assert pool.snapshot()[0]['ready']==1
    for i in range(5):
        values=unseal(db.setting(pool.key(a)));values['items'].append({'name':str(uuid.uuid4()),'cid':str(i+200),'mount':'/A','at':time.time()});db.save_setting(pool.key(a),seal(values))
    assert not pool.one() and len(calls)==1


def test_enqueued_native_copy_consumes_only_one_prepared_directory():
    a,b=account('A'),account('B');rid=mapped(a);name=str(uuid.uuid4())
    db.save_setting('gateway_policy',{'dynamic_enabled':True})
    db.save_setting(pool.key(b),seal({'items':[{'name':name,'cid':'123','mount':'/B','at':time.time()}]}))
    result=replicas.enqueue(rid,b['id'],1,dynamic=True,purpose='playback_pressure')
    with db.tx() as c:t=c.execute('SELECT * FROM replica_tasks WHERE id=%s',(uuid.UUID(result['id']),)).fetchone()
    assert t['context']['target_cid']=='123' and t['context']['directory_name']==name
    assert pool.snapshot()[1]['ready']==0
    assert replicas.enqueue(rid,b['id'],1,dynamic=True,purpose='playback_pressure')['id']==result['id']


def test_get_short_timeout_can_retry_but_post_uncertainty_is_not_deferred(monkeypatch):
    obj=object.__new__(feeds.Share115);obj.row=account('A');obj.cookie='test-only'
    monkeypatch.setattr(feeds,'account_slot',lambda row:nullcontext())
    from orchestrator import network_pool
    class Client:
        def request(self,*args,**kw):
            assert kw['timeout'].read==6
            raise httpx.ReadTimeout('test')
    @contextmanager
    def client():yield Client()
    monkeypatch.setattr(network_pool,'provider_client',client)
    token=mirror_runtime.urgent.set(True)
    try:
        with pytest.raises(Deferred) as e:obj.request('GET','/files')
        assert e.value.retry_after==2
        with pytest.raises(UpstreamError) as e:obj.request('POST','/files/add')
        assert not isinstance(e.value,Deferred)
    finally:mirror_runtime.urgent.reset(token)
