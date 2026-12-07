import uuid
from fastapi import HTTPException
from fastapi.testclient import TestClient
from psycopg.types.json import Jsonb
from orchestrator import db,hot_pool,replicas,gateway,sources,feeds,share_intake,workflow,media,sync,subscription_dispatch
from orchestrator.security import seal
from test_workflow import isolated,IDENT
from test_dec07_features import account,mapped
from test_request_dispatch import request,client_login

def test_optional_work_yields_to_io_pressure_without_treating_iowait_as_idle(monkeypatch):
    from orchestrator import background_budget
    monkeypatch.setattr('pathlib.Path.read_text',lambda *a,**kw:'some avg10=50.00 avg60=20.00 total=1\nfull avg10=25.50 avg60=10.00 total=1\n')
    assert background_budget.io_pressure()
    monkeypatch.setattr('pathlib.Path.read_text',lambda *a,**kw:'some avg10=1.00 avg60=2.00 total=1\nfull avg10=0.00 avg60=0.00 total=1\n')
    assert not background_budget.io_pressure()


def heat(a,title,item,viewers=1,size=100):
    rid=mapped(a,title)
    with db.tx() as c:
        c.execute('UPDATE resources SET emby_item_id=%s,emby_source_id=%s,size=%s WHERE id=%s',(item,'v'+item,size,rid))
        for i in range(viewers):hot_pool.record(c,str(i),item,'v'+item)
    return rid


def test_empty_pool_never_fills_from_whole_library(monkeypatch):
    a,b=account('A'),account('B');mapped(a)
    db.save_setting('gateway_policy',{'hot_pool_enabled':True})
    monkeypatch.setattr('orchestrator.automation.in_window',lambda:True)
    monkeypatch.setattr('orchestrator.background_budget.busy',lambda:False)
    assert hot_pool.one()
    with db.tx() as c:assert c.execute('SELECT count(*) AS n FROM replica_tasks').fetchone()['n']==0
    assert hot_pool.snapshot()['selected']==0


def test_legacy_hot_planner_cannot_bypass_enabled_rotating_pool():
    a,b=account('A'),account('B');rid=mapped(a)
    db.save_setting('gateway_policy',{'hot_pool_enabled':True,'auto_replicate':True})
    with db.tx() as c:
        for viewer in ('one','two'):c.execute("INSERT INTO playback_leases(viewer,item_id,connector_id,media_source_id,state,expires_at) VALUES(%s,'native',%s,'version','playing',now()+interval '1 minute')",(viewer,a['id']))
    replicas.plan_hot()
    with db.tx() as c:assert c.execute('SELECT count(*) AS n FROM replica_tasks').fetchone()['n']==0


def test_pool_uses_unique_recent_viewers_and_obeys_size_and_count():
    a=account();heat(a,'Popular','hot',3,700*1024**2);heat(a,'Cool','cold',1,700*1024**2)
    cfg=replicas.policy()|{'hot_pool_limit':20,'hot_pool_budget_gb':1}
    chosen,size=hot_pool.selected(cfg)
    assert [x['emby_item_id'] for x in chosen]==['hot'] and size==700*1024**2
    with db.tx() as c:c.execute("UPDATE mirror_heat SET last_seen=now()-interval '8 days' WHERE item_id='hot'")
    assert [x['emby_item_id'] for x in hot_pool.selected(cfg)[0]]==['cold']


def test_only_authenticated_confirmed_live_lease_records_heat():
    a=account();rid=mapped(a);viewer='a'*64
    db.save_setting('gateway_secret',seal({'token':'x'*40}))
    assert gateway.reserve(a['id'],'native',viewer,'version',rid)
    with db.tx() as c:assert c.execute('SELECT count(*) AS n FROM mirror_heat').fetchone()['n']==0
    body=gateway.PlaybackEvent(viewer=viewer,item_id='native',event='progress')
    with __import__('pytest').raises(HTTPException):gateway.playback(body,'wrong')
    gateway.playback(body,'x'*40)
    with db.tx() as c:
        first=c.execute('SELECT * FROM mirror_heat').fetchone();assert first
        dbvalue=c.execute("SELECT value FROM settings WHERE key='hot_pool_next'").fetchone()
        assert dbvalue
        c.execute("UPDATE settings SET value='123' WHERE key='hot_pool_next'")
    gateway.playback(body,'x'*40)
    with db.tx() as c:
        assert c.execute('SELECT * FROM mirror_heat').fetchone()['last_seen']==first['last_seen']
        assert c.execute("SELECT value FROM settings WHERE key='hot_pool_next'").fetchone()['value']==123
        c.execute("UPDATE playback_leases SET expires_at=now()-interval '1 second'")
        c.execute('DELETE FROM mirror_heat')
    gateway.playback(body,'x'*40)
    with db.tx() as c:assert c.execute('SELECT count(*) AS n FROM mirror_heat').fetchone()['n']==0


def test_pool_enqueues_finite_owned_task_not_permanent_baseline(monkeypatch):
    a,b=account('A'),account('B');rid=heat(a,'Hot','hot',2)
    db.save_setting('gateway_policy',{'hot_pool_enabled':True,'hot_retention_days':3})
    monkeypatch.setattr('orchestrator.automation.in_window',lambda:True)
    monkeypatch.setattr('orchestrator.background_budget.busy',lambda:False)
    assert hot_pool.one()
    with db.tx() as c:t=c.execute('SELECT * FROM replica_tasks').fetchone()
    assert t['source_id']==rid and t['target_id']==b['id']
    assert t['context']['purpose']=='hot_pool' and t['context']['retention_days']==3
    assert not hot_pool.one()


def test_existing_old_pool_occupancy_prevents_new_pool_overfill(monkeypatch):
    a,b=account('A'),account('B');hot=heat(a,'Hot','hot',2,700*1024**2)
    old=mapped(a,'Old');copy=mapped(b,'Old');tid=uuid.uuid4()
    with db.tx() as c:
        c.execute("INSERT INTO replica_tasks(id,source_id,target_id,state,context) VALUES(%s,%s,%s,'completed',%s)",(tid,old,b['id'],Jsonb({'purpose':'hot_pool','retention_days':1})))
        c.execute('UPDATE resources SET size=%s,labels=%s WHERE id=%s',(700*1024**2,Jsonb({'owned_replica':True,'replica_task':str(tid)}),copy))
    db.save_setting('gateway_policy',{'hot_pool_enabled':True,'hot_pool_budget_gb':1})
    monkeypatch.setattr('orchestrator.automation.in_window',lambda:True)
    monkeypatch.setattr('orchestrator.background_budget.busy',lambda:False)
    hot_pool.one()
    with db.tx() as c:assert c.execute('SELECT count(*) AS n FROM replica_tasks').fetchone()['n']==1


def test_pool_cap_serializes_pending_copies_across_targets():
    import pytest
    a,b,c=account('A'),account('B'),account('C');rid=heat(a,'Hot','hot',2,700*1024**2)
    db.save_setting('gateway_policy',{'hot_pool_enabled':True,'hot_pool_budget_gb':1})
    replicas.enqueue(rid,b['id'],3,dynamic=True,purpose='hot_pool')
    with pytest.raises(HTTPException) as error:replicas.enqueue(rid,c['id'],3,dynamic=True,purpose='hot_pool')
    assert '轮换池容量' in error.value.detail


def test_pool_renewal_preserves_explicit_and_cold_copy_deadlines(monkeypatch):
    a,b,c,d=[account(n) for n in ('A','B','C','D')];rid=heat(a,'Hot','hot',2)
    copies=[]
    with db.tx() as conn:
        for acc,purpose in [(b,'hot_pool'),(c,'manual'),(d,'manual')]:
            copy=mapped(acc);tid=uuid.uuid4();copies.append(copy)
            conn.execute("INSERT INTO replica_tasks(id,source_id,target_id,state,context) VALUES(%s,%s,%s,'completed',%s)",(tid,rid,acc['id'],Jsonb({'purpose':purpose,'retention_days':3,'dynamic':acc==d})))
            conn.execute("UPDATE resources SET emby_item_id='hot',emby_source_id='vhot',expires_at=now()+interval '1 hour',labels=%s WHERE id=%s",(Jsonb({'owned_replica':True,'replica_task':str(tid)}),copy))
        before={r['id']:r['expires_at'] for r in conn.execute('SELECT id,expires_at FROM resources WHERE id=ANY(%s)',(copies,)).fetchall()}
    db.save_setting('gateway_policy',{'hot_pool_enabled':True})
    monkeypatch.setattr('orchestrator.automation.in_window',lambda:True)
    monkeypatch.setattr('orchestrator.background_budget.busy',lambda:False)
    hot_pool.one()
    with db.tx() as conn:after={r['id']:r['expires_at'] for r in conn.execute('SELECT id,expires_at FROM resources WHERE id=ANY(%s)',(copies,)).fetchall()}
    assert after[copies[0]]>before[copies[0]]
    assert after[copies[1]]==before[copies[1]] and after[copies[2]]==before[copies[2]]


def test_single_episode_from_cloud_pack_but_not_automatic_torrent_pack(monkeypatch):
    a=account();row=a|{'kind':'dianying','enabled':True}
    identity={'source':'tmdb','media_id':223911,'media_type':'tv','season':1,'episode':170}
    candidate={'source':str(a['id']),'id':'pack','title':'仙逆 (2023) 仙逆 1-170集 SDR增强 第1季 · 第1-170集 2160p','size':191040145326,'seeders':1,'kind':'cloud_share'}
    monkeypatch.setattr(sources,'catalog',lambda:{str(a['id']):row})
    monkeypatch.setattr('orchestrator.rss_rules.candidates',lambda _:[])
    monkeypatch.setattr(sources,'query',lambda *a:[candidate])
    assert len(sources.collect(identity,'仙逆',['仙逆'],{'quality':'2160p'}))==1
    candidate['kind']='torrent'
    assert not sources.collect(identity,'仙逆',['仙逆'],{'quality':'2160p'})


def test_share_pack_scan_queues_only_bound_episode(monkeypatch):
    a=account();cfg={'target_account':str(a['id']),'identity':{'source':'tmdb','media_id':223911,'media_type':'tv','season':1,'episode':170,'episode_start':170,'episode_end':170},'collection_only':True}
    feed={'id':uuid.uuid4(),'kind':'share','provider':'115','name':'仙逆','config':cfg,'secret':seal({'url':'https://115cdn.com/s/test?password=test'})}
    class API:
        def __init__(self,*a):pass
        def scan(self,*a):return {'list':[{'fid':str(i),'n':str(i)+' 4K.mkv','s':123} for i in (169,170,171)]+[{'fid':'x','n':'mystery.mkv','s':123}],'count':4},{}
    monkeypatch.setattr(feeds,'Share115',API);recorded=[]
    monkeypatch.setattr(feeds,'record_entry',lambda f,e,s,i:recorded.append((e,i)))
    feeds.scan(feed)
    assert len(recorded)==1 and recorded[0][1]['episode']==170


def test_out_of_range_legacy_entry_never_calls_metadata_or_transfer(monkeypatch):
    monkeypatch.setattr(share_intake,'resolve_entry',lambda *a:(_ for _ in ()).throw(AssertionError('unnecessary metadata request')))
    entry={'id':uuid.uuid4(),'kind':'share','feed_name':'仙逆','title':'169 4K.mkv','secret':seal({'source_name':'169 4K.mkv'}),'identity':{},'config':{'auto_recognize':True,'collection_only':True,'identity':{'source':'tmdb','media_id':223911,'media_type':'tv','season':1,'episode_start':170,'episode_end':170}}}
    assert feeds.transfer_entry(entry)


def test_subscription_and_request_execution_defaults_are_independent():
    from orchestrator.api import app
    with TestClient(app) as client:
        headers=client_login(client)
        assert client.put('/api/subscriptions/dispatch-policy',json={'mode':'manual'},headers=headers).status_code==200
        assert client.get('/api/subscriptions/dispatch-policy').json()['mode']=='manual'
        assert client.get('/api/sync/status').json()['dispatch_policy']['mode']=='auto'
        with db.tx() as c:sync.ingest(request(),c)
        with db.tx() as c:j=c.execute('SELECT * FROM jobs').fetchone()
        assert j['state']=='searching' and j['policy']['execution_mode']=='auto'
        assert subscription_dispatch.mode({})=='manual' and subscription_dispatch.mode({'execution_mode':'auto'})=='auto'
        assert client.put('/api/sync/dispatch',json={'mode':'manual'},headers=headers).status_code==200
        assert client.put('/api/subscriptions/dispatch-policy',json={'mode':'auto'},headers=headers).status_code==200
        assert client.get('/api/sync/status').json()['dispatch_policy']['mode']=='manual'


def test_manual_subscription_stops_after_match_before_downloading(monkeypatch):
    from orchestrator import sources
    from test_sources_and_retention import source
    from types import SimpleNamespace
    source('emby')
    monkeypatch.setattr(workflow,'adapter',lambda *a:SimpleNamespace(find=lambda *a:[]))
    monkeypatch.setattr(media,'metadata',lambda *a:{'_title':'fixture'})
    candidate={'source':str(uuid.uuid4()),'id':'release','title':'fixture 2160p','size':100,'seeders':1,'kind':'cloud_share'}
    monkeypatch.setattr(sources,'collect',lambda *a,**kw:[candidate])
    j=workflow.create_job('fixture',IDENT,{'execution_mode':'manual'})
    claimed=workflow.claim('test');workflow.step(claimed)
    with db.tx() as c:row=c.execute('SELECT * FROM jobs WHERE id=%s',(j['id'],)).fetchone()
    assert row['state']=='blocked' and row['context']['dispatch_hold'] and row['context']['candidate_confirmation']
    assert not row['context'].get('dian_feed_id') and not row['context'].get('execution_confirmed')
    from orchestrator.api import app
    with TestClient(app) as client:
        headers=client_login(client)
        assert client.post('/api/jobs/'+str(j['id'])+'/execute',headers=headers,json={}).status_code==200
    with db.tx() as c:row=c.execute('SELECT * FROM jobs WHERE id=%s',(j['id'],)).fetchone()
    assert row['context']['execution_confirmed'] and not row['context']['dispatch_hold'] and row['state']=='searching'


def test_same_growing_share_can_target_different_episodes_without_whole_pack():
    a=account()
    url='https://115cdn.com/s/test?password=test'
    one={'source':'tmdb','media_id':223911,'media_type':'tv','season':1,'episode':169,'episode_start':169,'episode_end':169}
    first=share_intake.submit(share_intake.Intake(url=url,account_id=a['id'],identity=one))
    second=share_intake.submit(share_intake.Intake(url=url,account_id=a['id'],identity=one|{'episode':170,'episode_start':170,'episode_end':170}))
    assert first['id']!=second['id']
    assert share_intake.submit(share_intake.Intake(url=url,account_id=a['id'],identity=one))['skipped']
    with db.tx() as c:assert all(r['config']['collection_only'] for r in c.execute('SELECT config FROM feeds').fetchall())


def test_automatic_subscription_handoff_scans_and_transfers_once_without_manual_override(monkeypatch):
    from test_sources_and_retention import source
    from types import SimpleNamespace
    a=account();source('emby');site=source('dianying',target_account=str(a['id']))
    identity={'source':'tmdb','media_id':223911,'media_type':'tv','season':1,'episode':170}
    meta={'_title':'仙逆','_season':{'season_number':1,'episodes':[{'episode_number':170}]}}
    candidate={'source':site,'id':'release','title':'仙逆 1-170集 2160p','kind':'cloud_share','size':191040145326,'seeders':1}
    monkeypatch.setattr(media,'metadata',lambda *a,**k:meta)
    monkeypatch.setattr(sources,'collect',lambda *a,**kw:[candidate])
    monkeypatch.setattr(workflow,'adapter',lambda row:SimpleNamespace(find=lambda *a:[],acquire=lambda *a:'https://115cdn.com/s/test?password=test'))
    job=workflow.create_job('仙逆',identity,{'execution_mode':'auto','primary_account':str(a['id'])})
    workflow.step(workflow.claim('auto'))
    with db.tx() as c:f=c.execute('SELECT * FROM feeds').fetchone()
    assert f['config']['automatic_intake'] and not f['enabled'] and not f['manual_requested']
    assert f['config']['identity']['episode_start']==170 and f['config']['identity']['episode_end']==170
    assert not feeds.one(manual_only=True)
    with db.tx() as c:c.execute('UPDATE jobs SET cancel_requested=true WHERE id=%s',(job['id'],))
    assert not feeds.one()
    with db.tx() as c:c.execute('UPDATE jobs SET cancel_requested=false WHERE id=%s',(job['id'],))
    def scan(feed):
        feeds.record_entry(feed,{'title':'170 4K.mkv','size':123},{'fid':'170','source_name':'170 4K.mkv'},identity)
        return 600
    monkeypatch.setattr(feeds,'scan',scan)
    assert feeds.one() and not feeds.one()
    assert not feeds.transfer_one(manual_only=True)
    with db.tx() as c:c.execute('UPDATE jobs SET cancel_requested=true WHERE id=%s',(job['id'],))
    assert not feeds.transfer_one()
    with db.tx() as c:c.execute('UPDATE jobs SET cancel_requested=false WHERE id=%s',(job['id'],))
    calls=[]
    def transfer(e):
        calls.append(e)
        with db.tx() as c:c.execute("UPDATE feed_entries SET state='transferred' WHERE id=%s",(e['id'],))
    monkeypatch.setattr(feeds,'transfer_entry',transfer)
    assert feeds.transfer_one() and len(calls)==1 and not calls[0]['manual_run']
    assert not feeds.transfer_one()
