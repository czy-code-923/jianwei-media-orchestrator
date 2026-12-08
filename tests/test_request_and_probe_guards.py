import concurrent.futures
import hashlib
import hmac
import pytest
from fastapi import HTTPException
from fastapi.testclient import TestClient
from starlette.requests import Request
from psycopg.types.json import Jsonb
from orchestrator import api,db,gateway,probe_guard,request_guard,tv_playback,cloud_checks
from orchestrator.security import seal
from test_workflow import isolated
from test_sources_and_retention import source
from test_automation import resource,row
from test_tv_playback import setup

def request():return Request({'type':'http','method':'POST','path':'/api/cloud/accounts/fixture/probe','scheme':'http','server':('testserver',80),'headers':[],'query_string':b'','state':{}})

def test_mutating_action_singleflight_is_persistent_and_keeps_a_short_cooldown():
    def enter(i):
        r=request()
        try:request_guard.admit(r,'operator:'+str(i));return r.state.operation_lease
        except HTTPException as e:assert e.status_code==429
    with concurrent.futures.ThreadPoolExecutor(max_workers=8) as pool:results=list(pool.map(enter,range(12)))
    accepted=[r for r in results if r];assert len(accepted)==1
    request_guard.release(accepted[0])
    with pytest.raises(HTTPException):request_guard.admit(request(),'operator:new-session')
    with db.tx() as c:c.execute("UPDATE operation_leases SET expires_at=now()-interval '1 second'")
    request_guard.admit(request(),'operator:new-session')

def test_body_size_is_bounded_even_without_a_trusted_content_length():
    with TestClient(api.app) as client:
        headers={'X-JW-Intent':'admin','Content-Type':'application/json'}
        assert client.post('/api/login',content=iter([b'x'*70000,b'x'*70000]),headers=headers).status_code==413
        assert client.post('/api/login',content=b'x',headers=headers|{'Content-Length':'invalid'}).status_code==400
        assert client.post('/api/login',content=b'x',headers=headers|{'Content-Length':'-1'}).status_code==400

def test_private_head_uses_persisted_size_and_unsolicited_get_never_touches_cloud(monkeypatch):
    cid=source('openlist');rid=resource('/drive/file.mkv',account=cid,mapped=True,size=123)
    db.save_setting('gateway_secret',seal({'token':'x'*40}));sig=hmac.new(b'x'*40,str(rid).encode(),hashlib.sha256).hexdigest()
    monkeypatch.setattr(gateway,'choose',lambda *a,**k:pytest.fail('background extraction must not reach cloud'))
    with TestClient(gateway.app) as client:
        url='/internal/source/'+str(rid)+'?sig='+sig
        r=client.head(url);assert r.status_code==200 and r.headers['content-length']=='123' and not r.content
        assert client.get(url).status_code==429

def test_controlled_probe_shares_account_capacity_and_releases_on_failure():
    cid=source('openlist',play_max_concurrent=1);rid=resource('/drive/file.mkv',account=cid,mapped=True)
    with probe_guard.permission('native'):
        probe_guard.require_permission(row(rid))
        probe_guard.require_permission(row(rid))
        assert not gateway.reserve(cid,'native','a'*64)
    assert gateway.reserve(cid,'native','a'*64)
    with probe_guard.permission('native'):
        with pytest.raises(HTTPException):probe_guard.require_permission(row(rid))
    with db.tx() as c:assert c.execute("SELECT count(*) AS n FROM account_leases WHERE scope LIKE 'probe:%%'").fetchone()['n']==0


def test_background_probes_are_serialized_across_different_media_and_release():
    from orchestrator.adapters import Deferred
    with probe_guard.permission('first'):
        with pytest.raises(Deferred):
            with probe_guard.permission('second'):pytest.fail('overlapping ffprobe')
        with db.tx() as c:
            assert c.execute("SELECT count(*) AS n FROM operation_leases WHERE key LIKE 'probe:%%'").fetchone()['n']==2
    with pytest.raises(RuntimeError):
        with probe_guard.permission('second'):raise RuntimeError('probe failed')
    with probe_guard.permission('third'):pass
    with db.tx() as c:assert c.execute("SELECT count(*) AS n FROM operation_leases WHERE key LIKE 'probe:%%'").fetchone()['n']==0

def test_head_compatibility_requires_the_authenticated_backend_capability(monkeypatch):
    parent,tv,_=setup(monkeypatch)
    monkeypatch.setattr(cloud_checks,'http_probe',lambda *a,**k:{'direct_link':True,'range':True,'head':False,'size':123})
    body=tv_playback.Pair(playback_id=tv['id'],path='/video.mkv',confirm_same_account=True)
    with pytest.raises(HTTPException):tv_playback.bind(parent['id'],body)
    db.save_setting('gateway_head_metadata_supported',True)
    result=tv_playback.bind(parent['id'],body);assert result['head_compat'] and not result['head']
    with db.tx() as c:assert c.execute('SELECT config FROM connectors WHERE id=%s',(parent['id'],)).fetchone()['config']['head_compat']

def test_compatible_head_does_not_reserve_a_playback_slot_or_consume_start_budget():
    cid=source('openlist',redirect_compatible=True,head_compat=True,delivery_mode='direct')
    resource('/drive/file.mkv',account=cid,mapped=True,size=123)
    r=gateway.choose('native','Player','ip','a'*64,delivery=True,method='HEAD')
    assert r['mode']=='metadata' and r['size']==123
    with db.tx() as c:
        assert c.execute('SELECT count(*) AS n FROM playback_leases').fetchone()['n']==0
        assert c.execute('SELECT count(*) AS n FROM playback_starts').fetchone()['n']==0
