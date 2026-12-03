import httpx
from orchestrator import cloud
from test_workflow import isolated

def test_native_control_reuses_static_token_and_rotates_only_on_unauthorized(monkeypatch):
    calls=[];authorized=False
    def respond(request):
        nonlocal authorized
        calls.append(request.url.path)
        if request.url.path=='/api/auth/login':
            authorized=True;return httpx.Response(200,json={'code':200,'data':{'token':'fresh'}})
        return httpx.Response(200,json={'code':200,'data':[]} if authorized else {'code':401,'message':'expired'})
    original=httpx.Client
    monkeypatch.setattr(cloud.httpx,'Client',lambda **kw:original(**kw,transport=httpx.MockTransport(respond)))
    monkeypatch.setattr(cloud,'credentials',lambda:{'password':'fixture','token':'static-token'})
    with cloud.Control() as ctl:
        assert calls==[]
        ctl.storages();ctl.storages()
    assert calls==['/api/admin/storage/list','/api/auth/login','/api/admin/storage/list','/api/admin/storage/list']
