import time,uuid
import pytest
from types import SimpleNamespace
from psycopg.types.json import Jsonb
from orchestrator import db,media,workflow,indexer,subscription_plan,dianying,sources,feeds,path_repair
from orchestrator.security import seal
from test_workflow import isolated
from test_automation import TV,resource,row
from test_dec07_features import account
from test_path_repair import fixture,SHA

META={'_title':'仙逆','_season':{'season_number':1,'episodes':[{'episode_number':i,'air_date':'2020-01-01'} for i in range(161,171)]}}

def test_edited_range_refills_old_cancellations_but_not_current_cancel_or_existing_4k(monkeypatch):
    sid=uuid.uuid4();old=workflow.create_job('仙逆',TV|{'episode':161})
    with db.tx() as c:c.execute("UPDATE jobs SET state='cancelled' WHERE id=%s",(old['id'],))
    resource('/library/169.mkv',TV|{'episode':169},mapped=True,labels={'resolution':'2160p'})
    policy={'start_episode':161,'quality':'2160p','upgrade_quality':True,'_selection_revision':1}
    with db.tx() as c:c.execute('INSERT INTO subscriptions(id,title,identity,policy,enabled) VALUES(%s,%s,%s,%s,true)',(sid,'仙逆',Jsonb(TV),Jsonb(policy)))
    monkeypatch.setattr(media,'metadata',lambda *a,**kw:META)
    assert indexer.subscriptions()
    with db.tx() as c:
        jobs=c.execute('SELECT * FROM jobs').fetchall()
        assert len(jobs)==10 and not any(j['identity']['episode']==169 for j in jobs)
        current=next(j for j in jobs if j['identity']['episode']==161 and j['state']=='searching')
        assert current['generation']==2 and current['policy']['_selection_revision']==1
        c.execute("UPDATE jobs SET state='cancelled' WHERE id=%s",(current['id'],))
        c.execute('UPDATE subscriptions SET next_run=now()')
    assert indexer.subscriptions()
    with db.tx() as c:assert c.execute('SELECT count(*) AS n FROM jobs').fetchone()['n']==10

def test_explicit_refill_replaces_removed_completed_media_once(monkeypatch):
    sid=uuid.uuid4();old=workflow.create_job('仙逆',TV|{'episode':170})
    with db.tx() as c:
        c.execute("UPDATE jobs SET state='completed' WHERE id=%s",(old['id'],))
        c.execute('INSERT INTO subscriptions(id,title,identity,policy,enabled) VALUES(%s,%s,%s,%s,true)',(sid,'仙逆',Jsonb(TV),Jsonb({'start_episode':170,'_selection_revision':1})))
    monkeypatch.setattr(media,'metadata',lambda *a,**kw:META)
    indexer.subscriptions()
    with db.tx() as c:
        assert c.execute('SELECT count(*) AS n FROM jobs').fetchone()['n']==2
        c.execute('UPDATE subscriptions SET next_run=now()')
    indexer.subscriptions()
    with db.tx() as c:assert c.execute('SELECT count(*) AS n FROM jobs').fetchone()['n']==2

def test_only_selection_edits_or_explicit_refill_advance_cancel_boundary():
    old={'identity':TV,'policy':{'start_episode':170,'_selection_revision':3}}
    assert subscription_plan.edit_policy(old,TV,old['policy']|{'api_interval_seconds':3600})['_selection_revision']==3
    assert subscription_plan.edit_policy(old,TV,old['policy']|{'start_episode':161})['_selection_revision']==4
    p=subscription_plan.edit_policy(old,TV,old['policy']|{'refill_cancelled':True})
    assert p['_selection_revision']==4 and 'refill_cancelled' not in p

def test_unlocked_collection_acquired_once_for_different_episodes(monkeypatch):
    a=account()|{'kind':'dianying','secret':seal({'cookie':'fixture=1'}),'config':{'url':'https://m.dian115.com'}}
    adapter=dianying.Dianying(a);calls=[]
    monkeypatch.setattr(adapter,'browser',lambda action,*a,**kw: {'unlocked':True,'cost':0} if action=='probe' else calls.append(kw) or {'url':'https://115cdn.com/s/fixture123?password=abcd'})
    candidate={'id':'collection','dian_unlocked':True}
    assert adapter.acquire(candidate,TV|{'episode':161})==adapter.acquire(candidate,TV|{'episode':162})
    assert len(calls)==1
    with db.tx() as c:assert c.execute('SELECT count(*) AS n FROM dian_unlocks').fetchone()['n']==0

def test_cloud_pack_total_does_not_block_single_episode_file_limit(monkeypatch):
    a=account()|{'kind':'dianying'};sid=str(a['id'])
    candidate={'source':sid,'id':'pack','title':'仙逆 S01E001-E170 2160p','size':200*1024**3,'seeders':1,'kind':'cloud_share'}
    monkeypatch.setattr(sources,'catalog',lambda:{sid:a})
    monkeypatch.setattr(sources,'query',lambda *a,**kw:[candidate])
    policy={'max_size_gb':10,'quality':'2160p'}
    assert sources.collect(TV|{'episode':161},'仙逆',['仙逆'],policy)==[candidate]
    assert not sources.collect(TV|{'episode_start':1,'episode_end':170},'仙逆',['仙逆'],policy)

def test_old_native_location_checkpoint_is_rechecked_before_reusing(tmp_path,monkeypatch):
    rid,task,a,mapping=fixture(tmp_path)
    with db.tx() as c:c.execute("UPDATE resources SET provider_file_id='12' WHERE id=%s",(rid,))
    task['context'].update(candidate={'cid':'0','name':'old'},target='/drive/old',refreshed='/drive/old')
    class Provider:
        addition={'root_folder_id':'0'}
        def __init__(self,*a):pass
        def request(self,method,path,**kw):
            assert path=='/files/get_info'
            return {'data':[{'fid':'12','aid':120,'cid':'0','n':'old','s':100,'sha':SHA}]}
    monkeypatch.setattr(feeds,'Share115',Provider)
    assert path_repair.locate_native(task,row(rid),a) is None
    assert task['context']['provider_deleted'] and 'target' not in task['context']

def test_automatic_share_skips_duplicate_before_any_provider_write(monkeypatch):
    a=account();ident=TV|{'episode':169}
    resource('/drive/organized/169.mkv',ident,a['id'],mapped=True,labels={'resolution':'2160p'})
    fid,eid=uuid.uuid4(),uuid.uuid4()
    cfg={'automatic_intake':True,'target_account':str(a['id']),'quality':'2160p'}
    with db.tx() as c:
        c.execute("INSERT INTO feeds(id,name,kind,provider,secret,config) VALUES(%s,'fixture','share','115',%s,%s)",(fid,seal({}),Jsonb(cfg)))
        c.execute("INSERT INTO feed_entries(id,feed_id,fingerprint,title,identity,size,secret) VALUES(%s,%s,'fixture','169 4K.mkv',%s,100,%s)",(eid,fid,Jsonb(ident),seal({})))
        entry=c.execute('SELECT e.*,f.config,f.name AS feed_name,f.kind,f.provider FROM feed_entries e JOIN feeds f ON f.id=e.feed_id WHERE e.id=%s',(eid,)).fetchone()
    monkeypatch.setattr(feeds,'Share115',lambda *a:(_ for _ in ()).throw(AssertionError('duplicate must not call provider')))
    assert feeds.transfer_entry(entry)
    with db.tx() as c:assert c.execute('SELECT state FROM feed_entries WHERE id=%s',(eid,)).fetchone()['state']=='completed'

def test_pressure_copy_is_not_starved_by_manual_waiters_but_yields_to_real_link():
    from orchestrator.adapters import account_slot,Deferred
    from orchestrator.mirror_runtime import urgent
    a=account()
    with db.tx() as c:c.execute("INSERT INTO account_task_waiters VALUES(%s,%s,now()+interval '1 minute')",(uuid.uuid4(),a['id']))
    with pytest.raises(Deferred):
        with account_slot(a):pass
    token=urgent.set(True)
    try:
        with account_slot(a):pass
        with db.tx() as c:c.execute("INSERT INTO account_waiters VALUES(%s,%s,now()+interval '1 minute')",(uuid.uuid4(),a['id']))
        with pytest.raises(Deferred):
            with account_slot(a):pass
    finally:urgent.reset(token)

def test_subscription_missing_episode_precedes_bulk_library_import():
    old=workflow.create_job('bulk',TV|{'episode':1})
    sub=workflow.create_job('subscription',TV|{'episode':161},{'_subscription_id':str(uuid.uuid4())})
    with db.tx() as c:c.execute("UPDATE jobs SET state='importing',next_run=now()-interval '1 day' WHERE id=%s",(old['id'],))
    assert workflow.claim('worker')['id']==sub['id']

def test_collection_page_cache_is_account_and_password_scoped(monkeypatch):
    a=account();calls=[]
    monkeypatch.setattr(feeds,'driver_addition',lambda a:{'cookie':'fixture=1'})
    provider=feeds.Share115(a)
    monkeypatch.setattr(provider,'request',lambda *a,**kw:calls.append(kw) or {'data':{'list':[{'fid':'1','n':'161 4K.mkv','s':100}],'count':1}})
    url='https://115cdn.com/s/fixture123?password=abcd'
    assert provider.scan(url)==provider.scan(url)
    assert len(calls)==1
    provider.scan(url.replace('abcd','efgh'))
    assert len(calls)==2
