import json,time,uuid
from pathlib import Path
import httpx,pytest
from psycopg.types.json import Jsonb
from fastapi.testclient import TestClient
from orchestrator import db,media,workflow,recognition,reconcile,duplicates,gateway,adapters,automation,scan_schedule,people,config
from orchestrator.play_deadline import budget,remaining,timeout,SlowResolution
from test_workflow import isolated,IDENT
from test_sources_and_retention import source
from test_automation import resource,row

def test_same_content_queued_before_ingest_has_one_leader_then_reuses_native(monkeypatch):
    cid=source('openlist',root='/drive');sha='a'*40
    ids=[resource('/drive/'+n+'.mkv',IDENT,cid,sha) for n in ['one','copy']]
    jobs=[]
    for rid in ids:
        job=workflow.create_job('fixture',IDENT,resource_id=rid)
        ctx={'files':[workflow.resource_entry(row(rid))]}
        with db.tx() as c:c.execute("UPDATE jobs SET state='importing',context=%s WHERE id=%s",(Jsonb(ctx),job['id']))
        job['context']=ctx;jobs.append(job)
    assert not duplicates.before_import(jobs[0])
    with pytest.raises(adapters.Deferred):duplicates.before_import(jobs[1])
    with db.tx() as c:
        c.execute("UPDATE resources SET emby_item_id='same-native',emby_source_id='same-version',verified_at=now(),labels=%s WHERE id=%s",(Jsonb({'library_path':'/data/library/one.strm','metadata_path':'/data/metadata/one'}),ids[0]))
    assert recognition.equivalent(row(ids[1])) is None
    with db.tx() as c:c.execute("UPDATE jobs SET state='completed' WHERE id=%s",(jobs[0]['id'],))
    monkeypatch.setattr(recognition.OpenList,'__init__',lambda self,*args:None)
    monkeypatch.setattr(recognition.OpenList,'stat',lambda self,path:{'size':100,'hash_info':{'sha1':sha}})
    assert duplicates.before_import(jobs[1])
    assert row(ids[1])['emby_item_id']=='same-native' and row(ids[1])['labels']['library_path']=='/data/library/one.strm'
    assert jobs[1]['context']['equivalent_merged']

def test_distinct_versions_and_same_title_without_hash_are_never_deduplicated():
    cid=source('openlist',root='/drive')
    a=resource('/drive/a.mkv',IDENT,cid,'a'*40,mapped=True)
    b=resource('/drive/b.mkv',IDENT,cid,'b'*40)
    c=resource('/drive/c.mkv',IDENT,cid,'')
    for rid in [b,c]:
        job=workflow.create_job('fixture',IDENT,resource_id=rid);job['context']={'files':[workflow.resource_entry(row(rid))]}
        assert recognition.equivalent(row(rid)) is None and not duplicates.before_import(job)

def test_replaced_file_cannot_reuse_old_media_mapping_until_manual_confirmation():
    cid=source('openlist',root='/drive');rid=resource('/drive/a.mkv',IDENT,cid,'a'*40,mapped=True)
    with db.tx() as c:reconcile.observed(c,{'id':cid},'/drive/a.mkv',{'size':100,'hash_info':{'sha1':'b'*40}})
    replaced=row(rid)
    assert not replaced['emby_item_id'] and replaced['verified_at'] is None and replaced['labels']['content_changed']
    assert recognition.identify(replaced)['state']=='manual'
    with pytest.raises(Exception):recognition.queue_resource(rid)

def test_later_same_drive_duplicate_is_merged_without_new_strm(monkeypatch):
    cid=source('openlist',root='/drive');sha='a'*40
    a=resource('/drive/a.mkv',IDENT,cid,sha,mapped=True)
    b=resource('/drive/other/a.mkv',IDENT,cid,sha)
    monkeypatch.setattr(recognition.OpenList,'__init__',lambda self,*args:None)
    monkeypatch.setattr(recognition.OpenList,'stat',lambda self,p:{'size':100,'hash_info':{'sha1':sha}})
    assert recognition.queue_resource(b)['merged']
    assert row(a)['emby_item_id']==row(b)['emby_item_id']
    with db.tx() as c:assert not c.execute('SELECT 1 FROM jobs').fetchone()

def test_peak_toggle_retains_manual_batches_and_cancellation(monkeypatch):
    cfg=automation.DEFAULTS|{'scan_window_start':0,'scan_window_end':19}
    assert automation.in_window(cfg,18) and not automation.in_window(cfg,19) and not automation.in_window(cfg,23)
    assert automation.in_window(cfg|{'window_enabled':False},23)
    assert automation.in_window(cfg,0)
    db.save_setting('automation',cfg)
    a=resource('/cloud/auto.mkv');b=resource('/cloud/manual.mkv')
    auto=recognition.submit(recognition.AutoOrganize(ids=[a],organize=False),automatic=True)
    manual=recognition.submit(recognition.AutoOrganize(ids=[b],organize=False))
    monkeypatch.setattr(recognition,'identify',lambda r:{'state':'manual','reason':'confirm'})
    assert recognition.one(manual_only=True)
    with db.tx() as c:
        assert c.execute('SELECT cursor FROM resource_automation WHERE id=%s',(auto['id'],)).fetchone()['cursor']==0
        assert c.execute('SELECT cursor FROM resource_automation WHERE id=%s',(manual['id'],)).fetchone()['cursor']==1
    job=workflow.create_job('cancel',IDENT)
    with db.tx() as c:c.execute('UPDATE jobs SET cancel_requested=true WHERE id=%s',(job['id'],))
    assert workflow.claim('peak',manual_only=True)['id']==job['id']

def test_portraits_are_small_budgeted_and_can_be_disabled(tmp_path,monkeypatch):
    from types import SimpleNamespace
    monkeypatch.setattr(people.shutil,'disk_usage',lambda p:SimpleNamespace(free=100*1024**3))
    p=config.ROOT/'metadata/_people';p.mkdir(parents=True);(p/'a.jpg').write_bytes(b'x'*300000)
    assert people.usage()==300000 and people.allowed()
    db.save_setting('automation',{'people_images':False});assert not people.allowed()
    people.enqueue('movie',{'credits':{'cast':[{'id':1,'name':'Actor','profile_path':'/valid.jpg'}]}})
    assert not db.setting('people_queue:movie')
    db.save_setting('automation',{'people_images':True,'people_budget_mib':1});assert not people.allowed()

@pytest.mark.parametrize('transport_error',[httpx.ReadTimeout,httpx.RemoteProtocolError])
def test_slow_link_does_not_circuit_account_or_keep_reserved_slot(monkeypatch,transport_error):
    cid=source('openlist',root='/drive',redirect_compatible=True,play_max_concurrent=6)
    rid=resource('/drive/huge.mkv',IDENT,cid,mapped=True,size=98_888_781_986)
    calls=[]
    class Cloud:
        def __init__(self,*a):pass
        def link(self,*a,**kw):calls.append(1);raise transport_error('network')
    monkeypatch.setattr(gateway,'OpenList',Cloud)
    for n in range(2):
        with pytest.raises(Exception) as e:gateway.choose('native','CapyPlayer','ip','a'*64,delivery=True)
        assert e.value.status_code==503 and e.value.headers['Retry-After']=='2'
    assert len(calls)==1
    with db.tx() as c:
        assert not c.execute('SELECT 1 FROM playback_leases').fetchone()
        assert c.execute('SELECT failures,circuit_until FROM connectors WHERE id=%s',(cid,)).fetchone()=={'failures':0,'circuit_until':None}

def test_foreground_timeout_is_shorter_than_outer_gateway_and_never_extends():
    with budget(10):
        first=remaining()
        with budget(20):assert remaining()<=first
    assert remaining() is None
    with budget(.01):
        with pytest.raises(SlowResolution):remaining()


def test_merged_upload_still_cleans_staging_only_after_proofs(monkeypatch):
    import os
    from orchestrator.security import digest
    cid=source('openlist',root='/drive');source('emby');sha='a'*40
    resource('/drive/main.mkv',IDENT,cid,sha,mapped=True)
    rid=resource('/drive/copy.mkv',IDENT,cid,sha)
    job=workflow.create_job('uploaded-copy',IDENT,{'mode':'upload_then_delete','delete_after_upload':True,'retain_seeding':False},resource_id=rid)
    staging=config.ROOT/'staging/copy.mkv';staging.write_bytes(b'x'*100);os.utime(staging,(time.time()-120,time.time()-120))
    meta=config.ROOT/'metadata'/digest(media.asset_key(IDENT))/'metadata.json';meta.parent.mkdir(parents=True);meta.write_text('{}')
    ctx={'files':[workflow.resource_entry(row(rid))|{'staging':str(staging)}]}
    with db.tx() as c:c.execute("UPDATE jobs SET state='importing',context=%s WHERE id=%s",(Jsonb(ctx),job['id']))
    monkeypatch.setattr(recognition.OpenList,'__init__',lambda self,*args:None)
    monkeypatch.setattr(recognition.OpenList,'stat',lambda self,path:{'size':100,'hash_info':{'sha1':sha}})
    monkeypatch.setattr(workflow,'adapter',lambda row:object())
    workflow.step(workflow.claim('merge-upload'))
    assert not staging.exists() and row(rid)['emby_item_id']=='native'
    with db.tx() as c:
        assert c.execute('SELECT state FROM jobs WHERE id=%s',(job['id'],)).fetchone()['state']=='completed'
        assert c.execute('SELECT state FROM cleanup_receipts WHERE job_id=%s',(job['id'],)).fetchone()['state']=='deleted'


def test_cold_provider_can_use_twelve_seconds_without_exceeding_outer_budget():
    with budget():
        left=remaining();limits=timeout()
        assert 18<left<=19 and limits.read==12 and limits.connect==4
    with budget(5):
        assert timeout().read<=5 and timeout().connect<=4


def test_anonymous_probe_reuses_transport_and_clears_all_response_cookies(monkeypatch):
    import threading
    from orchestrator import network_pool
    actual=httpx.Client;opened=[];seen=[]
    def handler(request):
        seen.append((request.url.path,request.headers.get('user-agent')))
        assert 'cookie' not in request.headers and 'authorization' not in request.headers
        if request.url.path=='/start':return httpx.Response(307,headers={'Location':'https://cdn.example.test/end','Set-Cookie':'private=must-not-follow'})
        return httpx.Response(206,headers={'Content-Length':'1','Content-Type':'video/mp4','Set-Cookie':'private=must-not-persist'},content=b'x')
    def factory(**kw):
        kw.pop('transport',None)
        client=actual(transport=httpx.MockTransport(handler),**kw);opened.append(client);return client
    monkeypatch.setattr(httpx,'Client',factory);monkeypatch.setattr(network_pool,'_factory',factory);monkeypatch.setattr(network_pool,'_local',threading.local())
    monkeypatch.setattr(adapters,'endpoint',lambda url,*a:url)
    try:
        assert adapters.anonymous_media_link('https://cdn.example.test/start','first').endswith('/end')
        assert adapters.anonymous_media_link('https://cdn.example.test/next','second').endswith('/next')
        assert len(opened)==1 and not opened[0].cookies and seen==[('/start','first'),('/end','first'),('/next','second')]
    finally:
        for client in opened:client.close()


def test_probe_never_drains_a_large_file_when_upstream_ignores_range(monkeypatch):
    from contextlib import contextmanager
    from orchestrator import network_pool
    advanced=[]
    class Huge(httpx.SyncByteStream):
        def __iter__(self):
            yield b'x'
            advanced.append(True);raise AssertionError('Must not download the rest of the movie')
    @contextmanager
    def pool():
        with httpx.Client(transport=httpx.MockTransport(lambda r:httpx.Response(200,headers={'Content-Type':'video/mp4'},stream=Huge()))) as client:yield client
    monkeypatch.setattr(network_pool,'range_client',pool);monkeypatch.setattr(adapters,'endpoint',lambda url,*a:url)
    assert adapters.anonymous_media_link('https://cdn.example.test/huge','ua') and not advanced
