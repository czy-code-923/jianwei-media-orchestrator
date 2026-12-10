import uuid,time
from datetime import datetime
from zoneinfo import ZoneInfo
import pytest
from orchestrator import db,dianying,mirror_directories,cloud_mirrors
from orchestrator.security import seal
from orchestrator.adapters import Deferred
from test_workflow import isolated
from test_dec07_features import account

def provider():
    a=account()|{'kind':'dianying','secret':seal({'cookie':'fixture=1'}),'config':{'url':'https://m.dian115.com','allow_unlock':True,'daily_unlocks':25,'daily_points':50,'max_unlock_points':10}}
    return dianying.Dianying(a)

def test_config_allows_more_than_twenty_but_stays_bounded():
    assert dianying.validate_config({'daily_unlocks':250})['daily_unlocks']==250
    with pytest.raises(Exception):dianying.validate_config({'daily_unlocks':1001})

def test_confirmed_unpaid_intent_releases_budget_but_unknown_does_not(monkeypatch):
    p=provider();day=datetime.now(ZoneInfo('Asia/Shanghai')).date().isoformat()
    with db.tx() as c:c.execute("INSERT INTO dian_unlocks VALUES(%s,'same',%s,8,'intent','')",(p.row['id'],day))
    calls=[]
    def browser(action,*args,**kw):
        if action=='probe':return {'unlocked':False,'cost':8}
        calls.append(kw);return {'url':'https://115cdn.com/s/fixture123?password=abcd'}
    monkeypatch.setattr(p,'browser',browser)
    p.acquire({'id':'same','dian_unlocked':False,'dian_cost':8},{'source':'tmdb','media_id':1,'media_type':'tv'})
    assert len(calls)==1 and calls[0]['allow_unlock'] is True
    counts=dianying.budget(p.row);assert counts['completed']==1 and counts['pending']==0 and counts['points']==8

def test_point_budget_is_distinct_and_already_unlocked_does_not_spend(monkeypatch):
    p=provider();day=datetime.now(ZoneInfo('Asia/Shanghai')).date().isoformat()
    with db.tx() as c:c.execute("INSERT INTO dian_unlocks VALUES(%s,'old',%s,48,'intent','')",(p.row['id'],day))
    monkeypatch.setattr(p,'browser',lambda action,*a,**kw:{'unlocked':False,'cost':8} if action=='probe' else pytest.fail('budget exceeded must not purchase'))
    with pytest.raises(Deferred,match='积分预算不足'):p.acquire({'id':'new'},{'source':'tmdb','media_id':1,'media_type':'tv'})
    monkeypatch.setattr(p,'browser',lambda action,*a,**kw:{'unlocked':True,'cost':8} if action=='probe' else {'url':'https://115cdn.com/s/fixture123?password=abcd'})
    assert p.acquire({'id':'new'},{'source':'tmdb','media_id':1,'media_type':'tv'}).startswith('https://115cdn.com/')
    assert dianying.budget(p.row)['points']==48

def test_empty_directory_counter_reports_only_valid_usable_pool():
    a=account('A');a['config']['mirror_empty_directories']=3
    with db.tx() as c:
        c.execute('UPDATE connectors SET config=%s WHERE id=%s',(__import__('psycopg').types.json.Jsonb(a['config']),a['id']))
    values=[{'name':str(uuid.uuid4()),'cid':str(n+1),'mount':'/A','at':time.time()} for n in range(5)]
    values.append({'name':str(uuid.uuid4()),'cid':'99','mount':'/A','at':time.time()-90000})
    db.save_setting(mirror_directories.key(a),seal({'items':values}))
    result=mirror_directories.snapshot()[0]
    assert result['ready']==3 and result['target']==3 and result['surplus']==2


def test_interrupted_unlock_is_read_only_reconciled_without_repaying(monkeypatch):
    from orchestrator import workflow
    from psycopg.types.json import Jsonb
    p=provider();day=datetime.now(ZoneInfo('Asia/Shanghai')).date().isoformat()
    with db.tx() as c:
        c.execute("UPDATE connectors SET kind='dianying',config=%s,secret=%s WHERE id=%s",(Jsonb(p.row['config']),p.row['secret'],p.row['id']))
        c.execute("INSERT INTO dian_unlocks VALUES(%s,'pending',%s,8,'intent','')",(p.row['id'],day))
    j=workflow.create_job('fixture',{'source':'tmdb','media_id':1,'media_type':'movie'})
    with db.tx() as c:c.execute('UPDATE jobs SET context=%s WHERE id=%s',(Jsonb({'candidate':{'id':'pending','source':str(p.row['id'])}}),j['id']))
    calls=[]
    def probe(self,action,*a,**kw):
        calls.append(action);assert action=='probe';return {'unlocked':False,'cost':8}
    monkeypatch.setattr(dianying.Dianying,'browser',probe)
    assert dianying.reconcile_one()
    assert dianying.budget(p.row)['points']==0 and calls==['probe']
    assert not dianying.reconcile_one()
