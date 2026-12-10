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
    for i in range(pool.target_count(a)-1):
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
    obj=object.__new__(feeds.Share115);obj.row=account('A');obj.cookie='test-only';obj.priority=False
    monkeypatch.setattr(feeds,'account_slot',lambda row,scope='api':nullcontext())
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


@pytest.mark.parametrize('gate',['demand','waiter','link'])
@pytest.mark.parametrize('foreground,delay',[(False,10),(True,2)])
def test_pressure_copy_keeps_real_play_priority_but_uses_short_recovery(gate,foreground,delay):
    from orchestrator import adapters
    a=account('A')
    with db.tx() as c:
        if gate=='demand':c.execute("INSERT INTO playback_demands VALUES(%s,%s,now()+interval '1 minute')",(uuid.uuid4(),a['id']))
        elif gate=='waiter':c.execute("INSERT INTO account_waiters VALUES(%s,%s,now()+interval '1 minute')",(uuid.uuid4(),a['id']))
        else:c.execute("INSERT INTO account_leases(id,connector_id,scope,expires_at) VALUES(%s,%s,'link',now()+interval '1 minute')",(uuid.uuid4(),a['id']))
    token=mirror_runtime.urgent.set(foreground)
    try:
        with pytest.raises(Deferred) as error:
            with adapters.account_slot(a):pytest.fail('actual playing request must retain priority')
        assert error.value.retry_after==delay
    finally:mirror_runtime.urgent.reset(token)


def test_share_receive_explicitly_executes_and_preserves_before_send(monkeypatch):
    api=object.__new__(feeds.Share115);calls=[];before=lambda:None
    monkeypatch.setattr(api,'request',lambda *args,**kwargs:calls.append((args,kwargs)) or {'state':True})
    assert api.receive({'share_code':'fixture','receive_code':'test'},'123','456',before_send=before)['state']
    assert calls[0][1]['data']['is_check']==0 and calls[0][1]['before_send'] is before
    assert calls[0][1]['data']['cid']=='456' and calls[0][1]['data']['file_id']=='123'


@pytest.mark.parametrize('wrong_path',[False,True])
def test_prepared_directory_replica_expiry_uses_its_persisted_owner(monkeypatch,wrong_path):
    from test_expansion import replica_fixture
    main,secondary,source,target,tid,path=replica_fixture();name=str(uuid.uuid4());removed=[]
    actual=path.replace(str(tid),name)
    with db.tx() as c:
        c.execute("UPDATE replica_tasks SET context=context||%s WHERE id=%s",(__import__('psycopg').types.json.Jsonb({'directory_name':name,'directory_pool_reserved':str(tid)}),tid))
        c.execute('UPDATE resources SET path=%s WHERE id=%s',((path if wrong_path else actual),target))
    class Cloud:
        def __init__(self,row):self.row=row
        def stat(self,p):return {'size':10}
        def call(self,op,body):removed.append((self.row['id'],op,body))
    monkeypatch.setattr(replicas,'OpenList',Cloud)
    assert replicas.expire_one()
    with db.tx() as c:
        r=c.execute('SELECT available,retired_at FROM resources WHERE id=%s',(target,)).fetchone()
        assert r['available'] is wrong_path and bool(r['retired_at']) is not wrong_path
        assert c.execute('SELECT available FROM resources WHERE id=%s',(source,)).fetchone()['available']
    assert bool(removed) is not wrong_path
    if removed:assert removed==[(secondary,'remove',{'dir':actual.rsplit('/',1)[0],'names':['payload.mp4']})]


@pytest.mark.parametrize('age,foreground,delay',[(5,True,2),(5,False,5),(30,True,5),(70,True,30)])
def test_receive_visibility_wait_is_short_only_for_fresh_pressure_copy(monkeypatch,age,foreground,delay):
    from orchestrator import share_mirrors
    a=account('A');task={'id':uuid.uuid4(),'context':{'target_cid':'42','share_receive_intent':time.time()-age}}
    source={'path':'/A/file.mp4','size':100,'provider_hash':'abc'}
    class API:
        addition={}
        def __init__(self,row):pass
        def request(self,*args,**kw):return {'data':[]}
        def receive(self,*args,**kw):pytest.fail('uncertain receive must not be repeated')
    monkeypatch.setattr(share_mirrors,'Share115',API)
    token=mirror_runtime.urgent.set(foreground)
    try:
        with pytest.raises(Deferred) as error:share_mirrors.step(task,source,a,a)
        assert error.value.retry_after==delay
    finally:mirror_runtime.urgent.reset(token)



def test_missing_file_id_uses_content_hash_not_provider_tokenized_filename(monkeypatch):
    from orchestrator import cloud_mirrors
    from psycopg.types.json import Jsonb
    a=account('A');rid=mapped(a)
    with db.tx() as c:
        c.execute("UPDATE resources SET path='/A/功夫熊猫.Kung.Fu.Panda.S01E23.1080p.mkv',provider_file_id='',provider_hash=%s WHERE id=%s",('a'*40,rid))
        r=c.execute('SELECT * FROM resources WHERE id=%s',(rid,)).fetchone()
    calls=[]
    class API:
        addition={}
        def __init__(self,row):pass
        def request(self,method,path,**kwargs):
            calls.append((path,kwargs))
            return {'data':[{'fid':'123','n':r['path'].rsplit('/',1)[-1],'s':r['size'],'sha':'A'*40,'aid':'1'}]}
    monkeypatch.setattr(cloud_mirrors,'Share115',API)
    _,fid=cloud_mirrors.file_info(r,a)
    assert fid=='123' and len(calls)==1
    assert calls[0][1]['params']['search_value']=='a'*40 and calls[0][1]['params']['limit']==20
    assert calls[0][1]['params']['aid']==1
    with db.tx() as c:assert c.execute('SELECT provider_file_id FROM resources WHERE id=%s',(rid,)).fetchone()['provider_file_id']=='123'
