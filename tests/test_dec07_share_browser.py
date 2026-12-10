import uuid,time,json
import pytest
from psycopg.types.json import Jsonb
from fastapi import HTTPException
from fastapi.testclient import TestClient
from orchestrator import db,share_mirrors,replicas,drive_capabilities,copy_capabilities,dian_browser,dianying,dynamic_mirrors
from orchestrator.dian_codec import route
from orchestrator.security import seal,unseal
from orchestrator.adapters import Deferred,UpstreamError
from test_workflow import isolated
from test_dec07_features import account,mapped
from test_automation import row

def test_public_route_codec_and_cookie_domain_boundary():
    assert route('tv',223911)=='https://m.dian115.com/r/Bt0ohFPDIJ1B3W7bBJht2EuR'
    for args in [('other',1),('tv',0),('tv',True),('movie',1,-1)]:
        with pytest.raises(ValueError):route(*args)
    with pytest.raises(ValueError):dian_browser.normalize_cookies([{'name':'x','value':'y','domain':'evil.test'}])
    assert dianying.cookies({'cookie':'a=secret; b=two'})[0]['domain']=='m.dian115.com'

def test_share_method_is_directional_and_native_only(monkeypatch):
    a,b=account('A'),account('B');rid=mapped(a)
    assert copy_capabilities.pair(a,b)['method']=='cloud115'
    db.save_setting('share-copy:'+str(a['id']),{'state':'ready'})
    assert copy_capabilities.pair(a,b)['method']=='share115'
    assert copy_capabilities.pair(b,a)['method']=='cloud115'
    assert copy_capabilities.pair(a,b|{'enabled':False})['state']=='paused'
    different=b|{'config':b['config']|{'driver':'GoogleDrive'}}
    assert copy_capabilities.pair(a,different)['state']=='not_native'
    result=replicas.enqueue(rid,b['id'],1)
    with db.tx() as c:t=c.execute('SELECT * FROM replica_tasks WHERE id=%s',(uuid.UUID(result['id']),)).fetchone()
    assert t['context']['method']=='share115' and t['context']['retention_days']==1

def test_unknown_creation_not_replayed_and_secret_encrypted(monkeypatch):
    a=account();rid=mapped(a)
    with db.tx() as c:r=c.execute('SELECT * FROM resources WHERE id=%s',(rid,)).fetchone()
    tid=uuid.uuid4();calls=[]
    class Fake:
        def request(self,*args,**kwargs):calls.append((args,kwargs));return {'data':{'share_code':'testcode1','receive_code':'abcd'}}
    monkeypatch.setattr(share_mirrors.cloud_mirrors,'file_info',lambda *args:(Fake(),'123'))
    receipt=share_mirrors.create({'id':tid,'task_id':None},r,a)
    again=share_mirrors.create({'id':tid,'task_id':None},r,a)
    assert receipt['id']==again['id'] and len(calls)==1 and 'testcode1' not in receipt['secret']
    with db.tx() as c:c.execute("UPDATE cloud_share_receipts SET secret='',state='intent' WHERE id=%s",(receipt['id'],))
    with pytest.raises(UpstreamError):share_mirrors.create({'id':tid,'task_id':None},r,a)
    assert len(calls)==1

def test_head_compat_and_latest_probe_not_lost():
    row={'enabled':True,'config':{'driver':'115 Cloud','redirect_compatible':True},'health':{'ok':True,'playback_probes':{'playback':{'kind':'playback','state':'limited','tested_at':1}},'playback_probe':{'kind':'playback','state':'passed','direct_link':True,'range':True,'head':False,'head_compat':True,'tested_at':2}}}
    p=drive_capabilities.present(row)
    assert p['probes']['playback']['state']=='passed' and p['probes']['playback']['tested_at']==2
    assert 'proxy' not in p['probes']

def test_browser_auth_and_cookie_validation():
    with TestClient(dian_browser.app) as client:
        assert client.post('/collect',json={}).status_code==401
    with pytest.raises(HTTPException):dianying.validate_config({'url':'https://evil.test'})
    with pytest.raises(HTTPException):dianying.validate_config({'poll_seconds':1})
    assert dianying.validate_config({})['concurrency']==1
    with pytest.raises(ValueError):dian_browser.cached_login_identity([{'name':'portal_token','value':'invalid'}])

def test_card_identity_preserves_chinese_episode_range():
    v=dian_browser.card_value({'text':'Author\n仙逆 1-170集\n第1季 · 第 1-170 集\n4K\n177.92 GB','titles':['已解锁次数','解锁积分','仙逆 1-170集','115 网盘分享'],'cost':'8','unlocked':False})
    assert v['scope']=='第1季 · 第 1-170 集' and v['size']>177*1024**3 and v['cost']==8
    assert v['quality']=='2160p'

def test_uncertain_unlock_does_not_pay_again(monkeypatch):
    a=account();a=a|{'kind':'dianying','secret':seal({'cookie':'session=test'}),'config':{'url':'https://m.dian115.com','allow_unlock':True,'max_unlock_points':10,'daily_points':20,'daily_unlocks':5}}
    adapter=dianying.Dianying(a);calls=[]
    def browser(action,identity,**kwargs):
        if action=='probe':
            if calls:raise Deferred('probe unavailable; preserve uncertain reservation',retry_after=20)
            return {'unlocked':False,'cost':8}
        calls.append(kwargs);raise Deferred('uncertain',retry_after=20)
    monkeypatch.setattr(adapter,'browser',browser)
    candidate={'id':'candidate','dian_unlocked':False,'dian_cost':8}
    for i in range(2):
        with pytest.raises(Deferred):adapter.acquire(candidate,{'source':'tmdb','media_type':'tv','media_id':223911})
    assert len(calls)==1 and calls[0]['allow_unlock'] is True
    with db.tx() as c:assert c.execute('SELECT count(*) AS n FROM dian_unlocks').fetchone()['n']==1

def test_play_warmup_only_enqueues_and_obeys_current_switch():
    a=account('A');rid=mapped(a);r=row(rid)|{'config':a['config']}
    db.save_setting('gateway_policy',{'dynamic_enabled':True,'warm_on_play':False})
    assert not dynamic_mirrors.request([r],'viewer')
    db.save_setting('gateway_policy',{'dynamic_enabled':True,'warm_on_play':True})
    assert dynamic_mirrors.request([r],'viewer')
    with db.tx() as c:
        assert c.execute('SELECT reason FROM mirror_demands').fetchone()['reason']=='start_warmup'
        assert c.execute('SELECT count(*) AS n FROM replica_tasks').fetchone()['n']==0

def test_replica_recreation_uses_new_receipt_generation_and_rejects_uncertain_prior():
    a,b=account('A'),account('B');rid=mapped(a)
    result=replicas.enqueue(rid,b['id'],1);tid=uuid.UUID(result['id'])
    with db.tx() as c:
        old=c.execute('SELECT * FROM replica_tasks WHERE id=%s',(tid,)).fetchone()
        c.execute("UPDATE replica_tasks SET state='expired' WHERE id=%s",(tid,))
        receipt=uuid.uuid4()
        c.execute("INSERT INTO cloud_share_receipts(id,owner_key,connector_id,task_id,source_id,state) VALUES(%s,%s,%s,%s,%s,'intent')",(receipt,str(tid),a['id'],tid,rid))
    with pytest.raises(HTTPException):replicas.enqueue(rid,b['id'],3)
    with db.tx() as c:c.execute("UPDATE cloud_share_receipts SET state='revoked' WHERE id=%s",(receipt,))
    assert replicas.enqueue(rid,b['id'],3)['id']==str(tid)
    with db.tx() as c:new=c.execute('SELECT * FROM replica_tasks WHERE id=%s',(tid,)).fetchone()
    assert new['context']['share_generation']!=old['context']['share_generation']
    assert new['context']['retention_days']==3

def test_direction_fixture_evidence_does_not_mark_other_directions():
    a,b=account('A'),account('B')
    db.save_setting('copy-proof:'+str(a['id'])+':'+str(b['id']),{'source':str(a['id']),'target':str(b['id']),'method':'share115','range_verified':True,'hash_verified':True})
    items=copy_capabilities.matrix()['items']
    assert next(v for v in items if v['source']==str(a['id']) and v['target']==str(b['id']))['verified']
    assert not next(v for v in items if v['source']==str(b['id']) and v['target']==str(a['id']))['verified']
    rid=mapped(b)
    with db.tx() as c:c.execute("INSERT INTO replica_tasks(id,source_id,target_id,state,context) VALUES(%s,%s,%s,'expired',%s)",(uuid.uuid4(),rid,a['id'],Jsonb({'method':'cloud115','verified':True})))
    items=copy_capabilities.matrix()['items']
    assert next(v for v in items if v['source']==str(b['id']) and v['target']==str(a['id']))['verified']
