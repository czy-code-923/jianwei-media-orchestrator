import threading,time,uuid
from concurrent.futures import ThreadPoolExecutor
from types import SimpleNamespace
import pytest
from orchestrator import media,queue_capacity,queue_service,automation,db,workflow,recognition,feeds,people,config,share_mirrors,mirror_runtime,cloud_mirrors
from orchestrator.adapters import Deferred
from test_workflow import isolated,IDENT
from test_dec07_features import account
from test_automation import resource


@pytest.mark.parametrize('cached',[False,True])
def test_dian_pack_scope_overrides_sample_filename_and_keeps_exact_bounds(cached):
    candidate={'kind':'cloud_share','dian_unlocked':True,'title':'一斩苍穹 (2026) 一斩苍穹 - S01E01 - 第01集.mp4 etc 21 files 第1季 · 第 1-21 集 2160p',
               'alt_title':'一斩苍穹 (2026) 第1季 · 第 1-21 集'}
    if not cached:candidate['dian_scope']='第1季 · 第 1-21 集'
    ident={'media_type':'tv','season':1,'episode':21}
    assert media.candidate_scope(candidate)['pack']
    assert media.matches(candidate,ident,['一斩苍穹'])
    assert not media.matches(candidate,ident|{'episode':22},['一斩苍穹'])
    assert not media.matches(candidate,ident|{'season':2},['一斩苍穹'])
    candidate['dian_scope']='第1季 · 第 1-20 集'
    assert not media.matches(candidate,ident,['一斩苍穹'])


def test_pt_single_cannot_be_widened_by_other_pack_in_description():
    row={'kind':'torrent','title':'Test.S01E01.2160p','alt_title':'Test S01E01-E21'}
    assert not media.matches(row,{'media_type':'tv','season':1,'episode':21},['Test'])


@pytest.mark.parametrize('leaf,episode',[('一斩苍穹 - S01E21 - 第21集.mp4',21),('21 4K.mkv',21),('一斩苍穹.S01E01.mp4',None),('一斩苍穹.S02E21.mp4',None)])
def test_share_collection_sample_parent_cannot_override_child_episode(leaf,episode):
    ident=IDENT|{'media_type':'tv','season':1,'episode_start':21,'episode_end':21}
    feed={'kind':'share','name':'一斩苍穹','config':{'identity':ident,'collection_only':True}}
    result=feeds.entry_identity(feed,'一斩苍穹 - S01E01 - 第01集.mp4 etc 21 files/'+leaf)
    assert result.get('episode')==episode


def test_pressure_copy_uses_short_retry_without_bypassing_account_spacing(monkeypatch):
    from orchestrator import adapters
    a=account();monkeypatch.setattr(adapters.time,'sleep',lambda *a:None)
    with db.tx() as c:c.execute("UPDATE connectors SET next_allowed=now()+interval '5 seconds' WHERE id=%s",(a['id'],))
    for urgent,wanted in [(False,30),(True,2)]:
        token=mirror_runtime.urgent.set(urgent)
        try:
            with pytest.raises(Deferred) as e:
                with adapters.account_slot(a):pytest.fail('must not bypass pacing')
            assert e.value.retry_after==wanted
        finally:mirror_runtime.urgent.reset(token)


def test_queue_pressure_downgrades_new_work(monkeypatch):
    monkeypatch.setattr(queue_capacity,'host',lambda:{'memory_available_mib':8192})
    monkeypatch.setattr(queue_capacity.background_budget,'busy',lambda:True)
    assert set(queue_capacity.limits(queue_capacity.PRESETS['fast']).values())=={1}
    monkeypatch.setattr(queue_capacity.background_budget,'busy',lambda:False)
    monkeypatch.setattr(queue_capacity,'host',lambda:{'memory_available_mib':500})
    assert set(queue_capacity.limits(queue_capacity.PRESETS['fast']).values())=={1}


def test_concurrent_lanes_keep_manual_gates_and_hot_reload_without_interrupt(monkeypatch):
    cfg=dict(queue_capacity.PRESETS['balanced']);release=threading.Event();calls=[];lock=threading.Lock()
    monkeypatch.setattr(automation,'settings',lambda:cfg)
    monkeypatch.setattr(automation,'in_window',lambda cfg:False)
    monkeypatch.setattr(queue_capacity,'decision',lambda cfg:{'effective':{k:v for k,v in cfg.items() if k.endswith('_concurrency')}})
    def action(kind,manual_only):
        with lock:calls.append((kind,manual_only))
        release.wait(3)
    monkeypatch.setattr(workflow,'work_once',lambda owner,manual_only:action('job',manual_only))
    monkeypatch.setattr(recognition,'one',lambda manual_only:action('match',manual_only))
    monkeypatch.setattr(feeds,'transfer_one',lambda manual_only:action('transfer',manual_only))
    lanes=queue_service.Lanes()
    try:
        active=lanes.tick('fixture')
        assert sum(active.values())==5
        cfg.update(queue_capacity.PRESETS['quiet']);again=lanes.tick('fixture')
        assert sum(again.values())==5 # reducing admission never cancels in-flight work
        release.set()
        for future in lanes.running.values():future.result(timeout=3)
        assert sorted(x[0] for x in calls)==['job','job','match','match','transfer']
        assert all(x[1] for x in calls)
    finally:release.set();lanes.pool.shutdown(wait=True)


def test_parallel_workflow_claims_have_distinct_persistent_leases():
    jobs=[workflow.create_job(str(i),IDENT|{'media_id':i+100}) for i in range(4)]
    with ThreadPoolExecutor(max_workers=4) as pool:
        claimed=list(pool.map(lambda i:workflow.claim('lane-'+str(i)),range(4)))
    assert {str(x['id']) for x in claimed}=={str(x['id']) for x in jobs}
    assert workflow.claim('extra') is None


def test_dispatch_survives_unavailable_database_and_failed_error_logging(monkeypatch):
    from orchestrator import observability
    recovered=threading.Event();calls=[]
    def tick(self,owner):
        calls.append(owner)
        if len(calls)==1:raise RuntimeError('simulated database outage')
        self.effective={'workflow_concurrency':1};self.capacity={'effective':self.effective};recovered.set();return {}
    monkeypatch.setattr(queue_service.Lanes,'tick',tick)
    monkeypatch.setattr(observability,'error',lambda *a:(_ for _ in ()).throw(RuntimeError('audit database also offline')))
    stop,thread=queue_service.start('recover')
    try:assert recovered.wait(3) and thread.is_alive() and len(calls)>=2
    finally:stop.set();thread.join(timeout=3)


def test_parallel_episode_organizing_serializes_same_show_not_other_titles(monkeypatch):
    entered=threading.Event();release=threading.Event()
    def work(job,*args):
        if job['identity']['media_id']==123 and job['identity'].get('episode')==1:
            entered.set();release.wait(3)
        return ['ok']
    monkeypatch.setattr(media,'_organize',work)
    first=workflow.create_job('one',IDENT|{'media_type':'tv','season':1,'episode':1})
    second=workflow.create_job('two',IDENT|{'media_type':'tv','season':1,'episode':2})
    other=workflow.create_job('other',IDENT|{'media_id':456})
    with ThreadPoolExecutor(max_workers=2) as pool:
        future=pool.submit(media.organize,first,[],{})
        try:
            assert entered.wait(2)
            with pytest.raises(Deferred,match='同一作品'):media.organize(second,[],{})
            assert media.organize(other,[],{})==['ok']
        finally:release.set();future.result(timeout=3)
    assert media.organize(second,[],{})==['ok']


def test_portraits_pause_at_storage_floor_without_limiting_posters(monkeypatch):
    monkeypatch.setattr(people.shutil,'disk_usage',lambda p:SimpleNamespace(free=1024**3,total=100*1024**3))
    db.save_setting('automation',{'people_images':True,'people_budget_mib':4096})
    assert not people.allowed()
    report=people.capacity()
    assert report['reserve_bytes']==50*1024**3 and report['people_budget_mib']==4096


def test_fresh_mirror_directory_skips_only_pre_receive_empty_read(monkeypatch):
    target=account();source={'path':'/115-main/movie.mkv','size':100,'provider_hash':'abc'}
    task={'id':uuid.uuid4(),'context':{'target_cid':'42','fresh_directory_cid':'42','fresh_directory_at':time.time()}}
    class API:
        def request(self,*a,**kw):pytest.fail('brand new confirmed empty directory needs no list')
    monkeypatch.setattr(share_mirrors,'Share115',lambda a:API())
    monkeypatch.setattr(share_mirrors,'create',lambda *a:(_ for _ in ()).throw(Deferred('next phase')))
    with pytest.raises(Deferred):share_mirrors.step(task,source,target,target)
    assert task['context']['share_empty_checked']
    # Once a receive has been submitted, the exact destination must be read.
    task['context']['share_receive_intent']=int(time.time())
    monkeypatch.setattr(share_mirrors,'timed',lambda task,name,fn,*a,**kw:(_ for _ in ()).throw(RuntimeError('verify destination')))
    with pytest.raises(RuntimeError,match='verify destination'):share_mirrors.step(task,source,target,target)
