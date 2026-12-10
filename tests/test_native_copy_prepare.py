import threading,time,uuid
from types import SimpleNamespace
import pytest,httpx
from orchestrator import share_mirrors,mirror_runtime,cloud_mirrors,adapters,replicas,db
from test_workflow import isolated
from test_dec07_features import account,mapped
from test_automation import row

def test_origin_and_target_prepare_overlap_and_keep_playback_priority(monkeypatch):
    barrier=threading.Barrier(2);seen=[];task={'id':uuid.uuid4(),'context':{}}
    def prepare(*args):
        barrier.wait(timeout=2);seen.append(('target',mirror_runtime.urgent.get()));return '123'
    def create(*args):
        barrier.wait(timeout=2);seen.append(('source',mirror_runtime.urgent.get()));return {'id':1}
    monkeypatch.setattr(mirror_runtime,'prepare',prepare)
    monkeypatch.setattr(share_mirrors,'create',create)
    monkeypatch.setattr(share_mirrors,'restrict',lambda *a:None)
    monkeypatch.setattr(share_mirrors,'timed',lambda task,phase,fn,*a,**kw:fn(*a,**kw))
    monkeypatch.setattr(cloud_mirrors,'checkpoint',lambda task,ctx,**patch:ctx.update(patch))
    token=mirror_runtime.urgent.set(True)
    try:share_mirrors.prepare_copy(task,{}, {}, {},None,'/B/dir/file.mkv')
    finally:mirror_runtime.urgent.reset(token)
    assert sorted(seen)==[('source',True),('target',True)]
    assert task['context']['target_cid']=='123'

def test_failed_source_does_not_lose_completed_directory_receipt(monkeypatch):
    task={'id':uuid.uuid4(),'context':{}}
    monkeypatch.setattr(mirror_runtime,'prepare',lambda *a:'123')
    monkeypatch.setattr(share_mirrors,'create',lambda *a:(_ for _ in ()).throw(adapters.UpstreamError('uncertain share')))
    monkeypatch.setattr(share_mirrors,'timed',lambda task,phase,fn,*a,**kw:fn(*a,**kw))
    saved=[]
    def checkpoint(task,ctx,**patch):ctx.update(patch);saved.append(dict(ctx))
    monkeypatch.setattr(cloud_mirrors,'checkpoint',checkpoint)
    with pytest.raises(adapters.UpstreamError):share_mirrors.prepare_copy(task,{}, {}, {},None,'/B/dir/file.mkv')
    assert task['context']['target_cid']=='123' and saved[-1]['remote']=='/B/dir/file.mkv'


def test_reserved_destination_check_overlaps_source_preparation_without_receiving(monkeypatch):
    barrier=threading.Barrier(2);seen=[];task={'id':uuid.uuid4(),'context':{'target_cid':'123'}}
    class Target:
        row={}
        def request(self,*args,**kwargs):
            barrier.wait(timeout=2);seen.append(('target',mirror_runtime.urgent.get()));return {'data':[]}
    def create(*args):
        barrier.wait(timeout=2);seen.append(('source',mirror_runtime.urgent.get()));return {'id':1}
    monkeypatch.setattr(share_mirrors,'create',create)
    monkeypatch.setattr(share_mirrors,'restrict',lambda *a:None)
    monkeypatch.setattr(share_mirrors,'timed',lambda task,phase,fn,*a,**kw:fn(*a,**kw))
    token=mirror_runtime.urgent.set(True)
    try:assert share_mirrors.destination_listing(task,{}, {},Target())=={'data':[]}
    finally:mirror_runtime.urgent.reset(token)
    assert sorted(seen)==[('source',True),('target',True)]
    task['context']['share_receive_intent']=int(time.time());seen.clear()
    class Recovery:
        def request(self,*args,**kwargs):return {'data':[]}
    assert share_mirrors.destination_listing(task,{}, {},Recovery())=={'data':[]}
    assert seen==[] # An uncertain receive never starts another share preparation.


def test_failed_destination_waits_for_source_receipt_before_lease_can_release(monkeypatch):
    done=threading.Event();task={'id':uuid.uuid4(),'context':{'target_cid':'123'}}
    class Target:
        row={}
        def request(self,*args,**kwargs):raise adapters.UpstreamError('target failed')
    def create(*args):
        time.sleep(.05);done.set();return {'id':1}
    monkeypatch.setattr(share_mirrors,'create',create)
    monkeypatch.setattr(share_mirrors,'restrict',lambda *a:None)
    monkeypatch.setattr(share_mirrors,'timed',lambda task,phase,fn,*a,**kw:fn(*a,**kw))
    with pytest.raises(adapters.UpstreamError,match='target failed'):share_mirrors.destination_listing(task,{}, {},Target())
    assert done.is_set()

def test_source_restriction_reuses_same_thread_and_overlaps_destination_check(monkeypatch):
    restricted=threading.Event();threads=[];task={'id':uuid.uuid4(),'context':{'target_cid':'123'}}
    target={'id':uuid.uuid4()}
    class Target:
        row=target
        def request(self,*args,**kwargs):
            assert restricted.wait(2),'source restriction must not wait for directory completion'
            return {'data':[]}
    def create(*args):threads.append(threading.get_ident());return {'id':1}
    def restrict(receipt,origin,destination):
        assert destination is target
        threads.append(threading.get_ident());restricted.set()
    monkeypatch.setattr(share_mirrors,'create',create)
    monkeypatch.setattr(share_mirrors,'restrict',restrict)
    monkeypatch.setattr(share_mirrors,'timed',lambda task,phase,fn,*a,**kw:fn(*a,**kw))
    assert share_mirrors.destination_listing(task,{}, {},Target())=={'data':[]}
    assert len(threads)==2 and threads[0]==threads[1]

def test_native_proof_is_bound_to_account_hash_path_and_short_expiry(monkeypatch):
    task={'id':uuid.uuid4(),'context':{'target_cid':'123'}};source={'size':10,'provider_hash':'a'*40};target={'id':uuid.uuid4()}
    task['context']['native_copy_proof']=mirror_runtime.save_copy_proof(task,source,target,'/B/dir/file','456')
    assert mirror_runtime.copy_proof(task,source,target,'/B/dir/file')
    assert not mirror_runtime.copy_proof(task,source,target|{'id':uuid.uuid4()},'/B/dir/file')
    assert not mirror_runtime.copy_proof(task,source|{'provider_hash':'b'*40},target,'/B/dir/file')
    assert not mirror_runtime.copy_proof(task,source,target,'/B/other/file')
    task['context']['native_copy_proof']['at']-=31
    assert not mirror_runtime.copy_proof(task,source,target,'/B/dir/file')

def test_anonymous_range_proof_carries_size_and_exact_ua(monkeypatch):
    from contextlib import contextmanager
    from orchestrator import network_pool
    @contextmanager
    def client():
        with httpx.Client(transport=httpx.MockTransport(lambda r:httpx.Response(206,headers={'content-range':'bytes 0-0/1234','content-length':'1'},content=b'x'))) as c:yield c
    monkeypatch.setattr(network_pool,'range_client',client);monkeypatch.setattr(adapters,'endpoint',lambda *a:None)
    value=adapters.anonymous_media_link('https://cdn.example.test/movie','specific-ua')
    assert value.verified_total_size==1234 and value.verified_ua=='specific-ua'

def test_replica_reuses_only_fresh_native_identity_and_same_ua_range_proof(monkeypatch):
    a,b=account('A'),account('B');rid=mapped(a);source=row(rid)
    task={'id':uuid.uuid4(),'source_id':rid,'target_id':b['id'],'state':'verifying','context':{'method':'share115','target_cid':'123','remote_fid':'456','retention_days':1}}
    remote='/B/见微副本/'+str(task['id'])+'/'+source['path'].rsplit('/',1)[1]
    task['context']['native_copy_proof']=mirror_runtime.save_copy_proof(task,source,b,remote,'456')
    with db.tx() as c:c.execute("INSERT INTO replica_tasks(id,source_id,target_id,state) VALUES(%s,%s,%s,'verifying')",(task['id'],rid,b['id']))
    class Cloud:
        def __init__(self,*a):pass
        def stat(self,*a):pytest.fail('Fresh native hash/size receipt must avoid a duplicate stat')
        def link(self,path,ua):return adapters.VerifiedMediaURL('https://cdn.example.test/movie',source['size'],ua)
    monkeypatch.setattr(replicas,'OpenList',Cloud);monkeypatch.setattr(replicas,'endpoint',lambda *a:None)
    monkeypatch.setattr(replicas.httpx,'Client',lambda **kw:pytest.fail('Same-UA exact range proof already read the media byte'))
    replicas.step(task)
    with db.tx() as c:
        copy=c.execute('SELECT * FROM resources WHERE connector_id=%s AND path=%s',(b['id'],remote)).fetchone()
    assert copy['available'] and copy['provider_hash']==source['provider_hash'] and copy['verified_at']
