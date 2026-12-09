import time,uuid
from psycopg.types.json import Jsonb
from orchestrator import db,dynamic_mirrors,replicas,mirror_runtime
from orchestrator.adapters import Deferred
from orchestrator.security import seal
from test_workflow import isolated
from test_dec07_features import account,mapped

def test_fresh_overflow_wakes_a_deferred_plan_without_click_bursts(monkeypatch):
    a=account();rid=mapped(a);db.save_setting('gateway_policy',{'dynamic_enabled':True,'pressure_ratio':.7})
    with db.tx() as c:r=c.execute('SELECT * FROM resources WHERE id=%s',(rid,)).fetchone()|{'config':a['config']}
    monkeypatch.setattr(dynamic_mirrors.play_capacity,'usage',lambda *x:{'playing':6,'background':0,'probes':0,'demand':False})
    client={'ua':'test','ip':'127.0.0.1','item_id':'native'}
    assert dynamic_mirrors.request([r],'viewer',urgent=True,client=client)
    with db.tx() as c:c.execute("UPDATE mirror_demands SET next_run=now()+interval '5 minutes' WHERE source_id=%s",(rid,))
    assert dynamic_mirrors.request([r],'viewer',urgent=True,client=client)
    with db.tx() as c:
        assert c.execute('SELECT next_run>now() AS sleeping FROM mirror_demands WHERE source_id=%s',(rid,)).fetchone()['sleeping']
        c.execute("UPDATE operation_leases SET expires_at=now()-interval '1 second' WHERE key=%s",('mirror-demand-wake:'+str(rid),))
    assert dynamic_mirrors.request([r],'viewer',urgent=True,client=client)
    with db.tx() as c:assert c.execute('SELECT next_run<=now() AS awake FROM mirror_demands WHERE source_id=%s',(rid,)).fetchone()['awake']

def test_expired_playback_copy_does_not_keep_priority_over_current_viewers(monkeypatch):
    a,b=account('A'),account('B');one=mapped(a,'one','one');two=mapped(a,'two','two')
    old=replicas.enqueue(one,b['id'],1,dynamic=True,purpose='playback_pressure')
    new=replicas.enqueue(two,b['id'],1,dynamic=True,purpose='playback_pressure');now=int(time.time())
    for result,stamp in [(old,now-120),(new,now)]:
        client=seal({'ua':'player','ip':'127.0.0.1','viewer':'viewer','at':stamp,'urgent':True})
        with db.tx() as c:c.execute('UPDATE replica_tasks SET context=context||%s WHERE id=%s',(Jsonb({'playback_client':client,'playback_priority_at':stamp}),uuid.UUID(result['id'])))
    seen=[]
    def step(task):
        seen.append(task['id']);assert mirror_runtime.urgent.get();raise Deferred('retain provider pacing',retry_after=2)
    monkeypatch.setattr(replicas,'step',step)
    assert replicas.one() and seen==[uuid.UUID(new['id'])]
    assert not mirror_runtime.playback_urgent({'purpose':'playback_pressure','playback_client':seal({'ua':'x','ip':'x','viewer':'x','at':now-120,'urgent':True})})
    assert not mirror_runtime.playback_urgent({'purpose':'playback_pressure','playback_client':seal({'ua':'x','ip':'x','viewer':'x','at':now,'urgent':False})})

def test_busy_optional_budget_allows_a_current_viewer_but_keeps_provider_backoff(monkeypatch):
    a,b=account('A'),account('B');rid=mapped(a)
    db.save_setting('gateway_policy',{'dynamic_enabled':True,'pressure_ratio':.7})
    result=replicas.enqueue(rid,b['id'],1,dynamic=True,purpose='playback_pressure')
    with db.tx() as c:
        r=c.execute('SELECT * FROM resources WHERE id=%s',(rid,)).fetchone()|{'config':a['config']}
        c.execute("UPDATE replica_tasks SET next_run=now()+interval '10 minutes',error='provider 429 backoff' WHERE id=%s",(uuid.UUID(result['id']),))
    monkeypatch.setattr(dynamic_mirrors.play_capacity,'usage',lambda c,cid:{'playing':6 if cid==a['id'] else 0,'background':0,'probes':0,'demand':False})
    monkeypatch.setattr('orchestrator.background_budget.busy',lambda:True)
    assert dynamic_mirrors.request([r],'viewer',urgent=True,client={'ua':'test','ip':'127.0.0.1','item_id':'native'})
    assert dynamic_mirrors.one()
    with db.tx() as c:
        task=c.execute('SELECT * FROM replica_tasks WHERE id=%s',(uuid.UUID(result['id']),)).fetchone()
        assert task['next_run'].timestamp()>time.time()+500 and task['error']=='provider 429 backoff'
        assert mirror_runtime.playback_urgent(task['context'])

def test_dispatcher_itself_does_not_filter_current_overflow_as_optional_work(monkeypatch):
    from orchestrator import mirror_service,mirror_directories,background_budget
    a=account();rid=mapped(a);calls=[]
    db.save_setting('system',db.system()|{'paused':False})
    monkeypatch.setattr(background_budget,'busy',lambda:True)
    monkeypatch.setattr(dynamic_mirrors,'one',lambda:calls.append('plan'))
    monkeypatch.setattr(replicas,'one',lambda:calls.append('copy'))
    monkeypatch.setattr(mirror_directories,'one',lambda:calls.append('optional-empty-folder'))
    mirror_service.tick();assert calls==[]
    with db.tx() as c:c.execute("INSERT INTO mirror_demands(source_id,reason,expires_at) VALUES(%s,'playback_overflow',now()+interval '10 minutes')",(rid,))
    mirror_service.tick();assert calls==['plan','copy']
    db.save_setting('system',db.system()|{'paused':True});calls.clear()
    mirror_service.tick();assert calls==[]
