import time,uuid
from psycopg.types.json import Jsonb
from orchestrator import db,dynamic_mirrors,replicas
from test_workflow import isolated
from test_dec07_features import account,mapped


def test_four_accounts_select_bidirectionally_using_live_capacity(monkeypatch):
    accounts=[account(name,slots) for name,slots in [('A',6),('B',6),('C',12),('D',4)]]
    rows={}
    for a in accounts:
        rid=mapped(a)
        with db.tx() as c:
            c.execute('UPDATE resources SET emby_item_id=%s WHERE id=%s',(a['name']+'-native',rid))
            rows[a['id']]=c.execute('SELECT * FROM resources WHERE id=%s',(rid,)).fetchone()|{'config':a['config']}
    loads={a['id']:0 for a in accounts}
    def usage(c,cid):return {'playing':loads[cid],'background':0,'probes':0,'demand':False}
    monkeypatch.setattr(dynamic_mirrors.play_capacity,'usage',usage)
    cfg=replicas.policy()|{'dynamic_enabled':True,'auto_targets':True,'max_replicas':3}
    a,b,c,d=accounts
    for origin in accounts:
        targets=dynamic_mirrors.targets(rows[origin['id']],accounts,cfg)
        assert {x['id'] for x in targets}=={x['id'] for x in accounts if x['id']!=origin['id']}
    loads[b['id']]=3;loads[c['id']]=4;loads[d['id']]=2
    assert dynamic_mirrors.targets(rows[a['id']],accounts,cfg)[0]['id']==c['id']
    loads[a['id']]=0;loads[c['id']]=11;loads[d['id']]=3
    assert dynamic_mirrors.targets(rows[b['id']],accounts,cfg)[0]['id']==a['id']
    # Changing a slot limit applies to the next plan without a hardcoded A/B map.
    c['config']['play_max_concurrent']=24;c['config']['playback_limit']=24;loads[c['id']]=1;loads[a['id']]=2
    assert dynamic_mirrors.targets(rows[b['id']],accounts,cfg)[0]['id']==c['id']


def test_targets_exclude_disabled_receivers_backoff_and_background_pressure(monkeypatch):
    a,b,c,d=[account(x) for x in 'ABCD'];rid=mapped(a)
    with db.tx() as con:r=con.execute('SELECT * FROM resources WHERE id=%s',(rid,)).fetchone()|{'config':a['config']}
    cfg=replicas.policy()|{'max_replicas':4}
    loads={b['id']:(0,2),c['id']:(1,0),d['id']:(0,0)}
    monkeypatch.setattr(dynamic_mirrors.play_capacity,'usage',lambda con,cid:dict(zip(('playing','background'),loads[cid]))|{'probes':0,'demand':False})
    d['health']={'direct_backoff_until':time.time()+60}
    assert [x['id'] for x in dynamic_mirrors.targets(r,[a,b,c,d],cfg)]==[c['id'],b['id']]
    c['config']['receive_mirror']=False
    b['config']['playback_enabled']=False
    assert dynamic_mirrors.targets(r,[a,b,c,d],cfg)==[]


def test_two_primary_accounts_enqueue_each_direction_and_keep_media_anchor():
    a,b=account('A'),account('B');ra=mapped(a,'A-primary');rb=mapped(b,'B-primary')
    with db.tx() as c:
        c.execute("UPDATE resources SET emby_item_id='a-native' WHERE id=%s",(ra,))
        c.execute("UPDATE resources SET emby_item_id='b-native' WHERE id=%s",(rb,))
    for source,target in [(a,b),(b,a)]:db.save_setting('share-copy:'+str(source['id']),{'state':'ready'})
    first=replicas.enqueue(ra,b['id'],1,dynamic=True,purpose='playback_pressure')
    second=replicas.enqueue(rb,a['id'],1,dynamic=True,purpose='playback_pressure')
    with db.tx() as c:
        one=c.execute('SELECT * FROM replica_tasks WHERE id=%s',(uuid.UUID(first['id']),)).fetchone()
        two=c.execute('SELECT * FROM replica_tasks WHERE id=%s',(uuid.UUID(second['id']),)).fetchone()
    assert (one['source_id'],one['target_id'])==(ra,b['id'])
    assert (two['source_id'],two['target_id'])==(rb,a['id'])
    assert one['context']['method']==two['context']['method']=='share115'
