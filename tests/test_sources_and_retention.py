import uuid,datetime
import pytest
from psycopg.types.json import Jsonb
from orchestrator import db,sources,replicas,workflow,gateway
from orchestrator.security import seal
from test_workflow import isolated,IDENT

def source(kind='mteam',**cfg):
    sid=uuid.uuid4()
    with db.tx() as c:c.execute('INSERT INTO connectors(id,kind,name,enabled,config,secret) VALUES(%s,%s,%s,true,%s,%s)',(sid,kind,str(sid),Jsonb({'url':'https://fixture.example',**cfg}),seal({})))
    return str(sid)

def candidate(sid,title='Fixture.2025.2160p',rss=False):return {'source':sid,'id':title,'title':title,'size':100,'seeders':5,'rss':rss}

def test_source_scope_applies_to_cached_rss_and_parent_account():
    a=source();b=source();rss=source('rss',download_site_id=a)
    rows=sources.catalog();choices=[candidate(rss,rss=True),candidate(b)]
    assert [x['source'] for x in sources.rank(choices,{'source_mode':'only','site_ids':[a]},rows)]==[rss]
    with db.tx() as c:c.execute('UPDATE connectors SET config=config||%s WHERE id=%s',(Jsonb({'download_enabled':False}),uuid.UUID(a)))
    assert not sources.rank(choices,{'source_mode':'only','site_ids':[a]},sources.catalog())
    assert sources.rank(choices,{'source_mode':'prefer','site_ids':[a]},sources.catalog())[0]['source']==b

def test_low_ratio_and_temporary_pause_do_not_participate():
    low=source(ratio_current=.2,ratio_floor=1);paused=source(download_paused_until=9999999999);ok=source()
    assert [x['source'] for x in sources.rank([candidate(low),candidate(paused),candidate(ok)],{},sources.catalog())]==[ok]

def test_cache_needs_target_quality_otherwise_api_is_consulted(monkeypatch):
    from orchestrator import rss_rules,media
    api=source();rss=source('rss',subscription_only=True);calls=[]
    monkeypatch.setattr(media,'matches',lambda *a:True)
    monkeypatch.setattr(rss_rules,'candidates',lambda ident:[candidate(rss,'Fixture.1080p',True)])
    class Provider:
        def search(self,*a):calls.append(api);return [candidate(api)]
    monkeypatch.setattr(sources,'adapter',lambda row:Provider())
    result=sources.collect(IDENT,'Fixture',['Fixture'],{'quality':'2160p'})
    assert result[0]['source']==api and calls==[api]
    calls.clear();monkeypatch.setattr(rss_rules,'candidates',lambda ident:[candidate(rss,rss=True)])
    assert sources.collect(IDENT,'Fixture',[],{'quality':'2160p'})[0]['source']==rss and not calls
    rejected=[sources.fingerprint(candidate(rss,rss=True))]
    assert sources.collect(IDENT,'Fixture',[],{'quality':'2160p'},rejected=rejected)[0]['source']==api

def test_preferred_fallback_and_quality_priority_are_deterministic():
    a=source(download_priority=90);b=source(download_priority=10);rows=sources.catalog()
    choices=[candidate(a,'Fixture.1080p'),candidate(b)]
    assert sources.rank(choices,{'quality':'2160p'},rows)[0]['source']==b
    assert sources.rank(choices,{'quality':'2160p','source_mode':'prefer','site_ids':[a]},rows)[0]['source']==a
    assert sources.rank(choices,{'quality':'2160p','source_mode':'prefer','site_ids':[a,b]},rows)[0]['source']==b
    with db.tx() as c:c.execute('UPDATE connectors SET enabled=false WHERE id=%s',(uuid.UUID(a),))
    assert sources.rank(choices,{'source_mode':'prefer','site_ids':[a]},sources.catalog())[0]['source']==b

def test_episode_policy_snapshot_and_repeated_checks_do_not_rewrite_old_deadlines(monkeypatch):
    main=source('openlist',root='/main',redirect_compatible=True);second=source('openlist',root='/second',redirect_compatible=True)
    ident={'source':'tmdb','media_id':123,'media_type':'tv','season':1,'episode':1}
    p={'primary_account':main,'secondary_accounts':[{'account_id':second,'retention_days':3}]}
    old=workflow.create_job('Fixture',ident,p)
    newer=workflow.create_job('Fixture',ident|{'episode':2},p|{'secondary_accounts':[{'account_id':second,'retention_days':7}]})
    duplicate=workflow.create_job('Fixture',ident,p|{'secondary_accounts':[]})
    assert duplicate['id']==old['id'] and duplicate['policy']['secondary_accounts'][0]['retention_days']==3
    assert newer['policy']['secondary_accounts'][0]['retention_days']==7
    calls=[];monkeypatch.setattr(replicas,'enqueue',lambda s,t,d:calls.append((str(s),str(t),d)))
    entry={'id':str(uuid.uuid4()),'connector_id':main}
    replicas.plan_job(old|{'context':{'files':[entry]}});replicas.plan_job(newer|{'context':{'files':[entry]}})
    assert [x[2] for x in calls]==[3,7]

def test_expired_mapping_snapshot_cannot_reserve_even_if_account_is_healthy():
    sid=source('openlist');rid=uuid.uuid4()
    with db.tx() as c:c.execute("INSERT INTO resources(id,connector_id,asset_key,path,size,expires_at) VALUES(%s,%s,'fixture','/fixture',100,now()-interval '1 minute')",(rid,uuid.UUID(sid)))
    assert not gateway.reserve(uuid.UUID(sid),'native','viewer','version',rid)
    with db.tx() as c:
        c.execute('UPDATE resources SET expires_at=NULL WHERE id=%s',(rid,))
    assert gateway.reserve(uuid.UUID(sid),'native','viewer','version',rid)


@pytest.mark.parametrize('changed_during_probe',[False,True])
def test_expiry_cloud_slots_run_outside_locks_and_revalidate_paths(monkeypatch,changed_during_probe):
    from contextlib import contextmanager
    from orchestrator.adapters import account_slot
    main=source('openlist',root='/main',interval_seconds=1);second=source('openlist',root='/second',interval_seconds=1)
    sid=uuid.uuid4();rid=uuid.uuid4();tid=uuid.uuid4();path='/second/见微副本/'+str(tid)+'/file.bin'
    with db.tx() as c:
        c.execute("INSERT INTO resources(id,connector_id,asset_key,path,size,emby_item_id,emby_source_id,verified_at) VALUES(%s,%s,'expiry','/main/file.bin',100,'native','version',now())",(sid,uuid.UUID(main)))
        c.execute("INSERT INTO resources(id,connector_id,asset_key,path,size,emby_item_id,emby_source_id,verified_at,expires_at,labels) VALUES(%s,%s,'expiry',%s,100,'native','version',now(),now()-interval '11 minutes',%s)",(rid,uuid.UUID(second),path,Jsonb({'owned_replica':True})))
        c.execute("INSERT INTO replica_tasks(id,source_id,target_id,state,context) VALUES(%s,%s,%s,'completed',%s)",(tid,sid,uuid.UUID(second),Jsonb({'resource_id':str(rid)})))
        row=c.execute('SELECT r.*,%s::uuid AS source_id,%s::uuid AS task_id FROM resources r WHERE id=%s',(sid,tid,rid)).fetchone()
    original_tx=db.tx
    @contextmanager
    def bounded_tx():
        with original_tx() as c:
            c.execute("SET LOCAL lock_timeout='700ms'")
            yield c
    monkeypatch.setattr(db,'tx',bounded_tx)
    removed=[]
    class Cloud:
        def __init__(self,row):self.row=row
        def stat(self,p):
            with account_slot(self.row):
                if p==path and changed_during_probe:
                    with db.tx() as c:c.execute("UPDATE resources SET path=path||'.changed' WHERE id=%s",(rid,))
                return {'size':100}
        def call(self,method,body):
            with account_slot(self.row):removed.append(body)
    monkeypatch.setattr(replicas,'OpenList',Cloud)
    assert replicas._expire_claim(row) is (not changed_during_probe)
    with db.tx() as c:
        current=c.execute('SELECT available,retired_at FROM resources WHERE id=%s',(rid,)).fetchone()
        assert current['available'] is changed_during_probe
        assert bool(current['retired_at']) is (not changed_during_probe)
    assert bool(removed) is (not changed_during_probe)

def test_verification_replay_preserves_committed_replica_expiry(monkeypatch):
    main=source('openlist',root='/main',redirect_compatible=True);second=source('openlist',root='/second',redirect_compatible=True)
    rid=uuid.uuid4();tid=uuid.uuid4()
    with db.tx() as c:c.execute("INSERT INTO resources(id,connector_id,asset_key,path,size,emby_item_id,emby_source_id,verified_at) VALUES(%s,%s,'fixture','/main/file.mp4',100,'native','version',now())",(rid,uuid.UUID(main)))
    class Cloud:
        def __init__(self,row):pass
        def stat(self,path):return {'size':100}
        def link(self,*args):return 'https://cdn.example/file'
    class Response:
        status_code=206;headers={'content-range':'bytes 0-0/100'}
        def __enter__(self):return self
        def __exit__(self,*args):pass
        def iter_bytes(self,**kw):yield b'x'
    class Client:
        def __init__(self,**kw):pass
        def __enter__(self):return self
        def __exit__(self,*args):pass
        def stream(self,*a,**kw):return Response()
    monkeypatch.setattr(replicas,'OpenList',Cloud);monkeypatch.setattr(replicas,'endpoint',lambda x:x);monkeypatch.setattr(replicas.httpx,'Client',Client)
    task={'id':tid,'source_id':rid,'target_id':uuid.UUID(second),'state':'verifying','context':{'retention_days':3}}
    with db.tx() as c:c.execute("INSERT INTO replica_tasks(id,source_id,target_id,state,context) VALUES(%s,%s,%s,'verifying',%s)",(tid,rid,uuid.UUID(second),Jsonb(task['context'])))
    replicas.step(task)
    with db.tx() as c:
        row=c.execute('SELECT expires_at FROM resources WHERE id<>%s',(rid,)).fetchone();expiry=row['expires_at']
        c.execute("UPDATE resources SET expires_at=expires_at-interval '1 day' WHERE id<>%s",(rid,))
    replicas.step(task)
    with db.tx() as c:assert c.execute('SELECT expires_at FROM resources WHERE id<>%s',(rid,)).fetchone()['expires_at']==expiry-datetime.timedelta(days=1)

def test_torrent_failure_before_downloader_submission_requeues_other_candidates(monkeypatch):
    import shutil
    from orchestrator.adapters import UpstreamError
    sid=source();source('emby');source('qbittorrent')
    job=workflow.create_job('Fixture',IDENT,{'mode':'local'})
    with db.tx() as c:c.execute("UPDATE jobs SET state='downloading',context=%s WHERE id=%s",(Jsonb({'candidate':candidate(sid),'expected':[]}),job['id']))
    job=workflow.claim('fixture')
    class Provider:
        def find(self,*args):return []
        def api(self,*args,**kwargs):
            class Result:
                def json(self):return []
            return Result()
        def torrent(self,*args):raise UpstreamError('temporary source throttle',429)
        def add(self,*args):pytest.fail('failed torrent must not be submitted')
    monkeypatch.setattr(workflow,'adapter',lambda row:Provider())
    monkeypatch.setattr(shutil,'disk_usage',lambda path:type('Disk',(),{'free':1000*1024**3})())
    workflow.step(job)
    with db.tx() as c:
        current=c.execute('SELECT state,context FROM jobs WHERE id=%s',(job['id'],)).fetchone()
        assert current['state']=='searching' and 'candidate' not in current['context']
        assert current['context']['rejected_candidates']==[sources.fingerprint(candidate(sid))]
