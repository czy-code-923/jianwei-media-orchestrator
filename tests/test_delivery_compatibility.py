import httpx,pytest
from fastapi.testclient import TestClient
from orchestrator import gateway,stream_proxy,adapters
from orchestrator.security import GuardError
from test_workflow import isolated
from test_stream_proxy_and_login import setup_proxy

def test_optional_driver_cookie_is_omitted_and_anonymous_signed_url_is_allowed(monkeypatch):
    calls=[];Client=httpx.Client
    monkeypatch.setattr(adapters,'endpoint',lambda x,*a:x)
    def server(r):calls.append(r);return httpx.Response(206,headers={'Content-Type':'video/mp4','Content-Range':'bytes 0-0/100'},content=b'x')
    monkeypatch.setattr(adapters.httpx,'Client',lambda **k:Client(transport=httpx.MockTransport(server)))
    obj=adapters.OpenList({'id':'fixture','kind':'openlist','config':{'url':'https://openlist.example','managed_cloud':True,'root':'/drive'},'secret':''})
    monkeypatch.setattr(obj,'json',lambda *a,**k:{'code':200,'data':{'url':'https://cdn.example/file?signature=fixture','header':{'Cookie':['account-secret'],'Content-Type':['application/json']}}})
    assert obj.link('/drive/file.mp4','Player')=='https://cdn.example/file?signature=fixture'
    assert len(calls)==1 and 'cookie' not in calls[0].headers and 'authorization' not in calls[0].headers

def test_cdn_chain_returns_final_url_without_authorization_headers(monkeypatch):
    requests=[];checked=[];Client=httpx.Client
    def server(r):
        requests.append(r)
        if r.url.host=='origin.example':return httpx.Response(302,headers={'Location':'https://cdn.example/file?signature=fixture'})
        return httpx.Response(206,headers={'Content-Range':'bytes 0-0/10','Content-Type':'video/mp4'},content=b'x')
    monkeypatch.setattr(gateway,'endpoint',lambda u:checked.append(u))
    monkeypatch.setattr(gateway.httpx,'Client',lambda **k:Client(transport=httpx.MockTransport(server)))
    assert gateway.verified_direct_url('https://origin.example/file','Player')=='https://cdn.example/file?signature=fixture'
    assert len(checked)==2 and len(requests)==2
    assert all('authorization' not in r.headers and 'cookie' not in r.headers and r.headers['Range']=='bytes=0-0' for r in requests)

def test_cdn_chain_checks_each_target_and_rejects_html_and_loops(monkeypatch):
    Client=httpx.Client;requests=[]
    def endpoint(url):
        if '127.0.0.1' in url:raise GuardError('private target')
    def server(r):requests.append(r);return httpx.Response(302,headers={'Location':'https://127.0.0.1/private'})
    monkeypatch.setattr(gateway,'endpoint',endpoint)
    monkeypatch.setattr(gateway.httpx,'Client',lambda **k:Client(transport=httpx.MockTransport(server)))
    with pytest.raises(GuardError):gateway.verified_direct_url('https://origin.example/file','Player')
    assert len(requests)==1
    monkeypatch.setattr(gateway.httpx,'Client',lambda **k:Client(transport=httpx.MockTransport(lambda r:httpx.Response(200,headers={'Content-Type':'text/html'},content=b'error page'))))
    with pytest.raises(Exception):gateway.verified_direct_url('https://origin.example/file','Player')
    monkeypatch.setattr(gateway.httpx,'Client',lambda **k:Client(transport=httpx.MockTransport(lambda r:httpx.Response(302,headers={'Location':'/again'}))))
    with pytest.raises(Exception):gateway.verified_direct_url('https://origin.example/file','Player')

def test_proxy_plain_head_uses_bounded_vendor_head_and_reports_whole_size(monkeypatch):
    setup_proxy(monkeypatch);Client=httpx.Client;seen=[]
    def server(r):
        seen.append(r);assert r.method=='HEAD' and r.headers['Range']=='bytes=0-0'
        return httpx.Response(206,headers={'Content-Length':'1','Content-Range':'bytes 0-0/80009050','Content-Type':'video/x-matroska'},stream=httpx.ByteStream(b''))
    monkeypatch.setattr(stream_proxy.httpx,'Client',lambda **k:Client(transport=httpx.MockTransport(server)))
    d=gateway.choose('native','Player','ip','a'*64,media_source_id='version',delivery=True)
    with TestClient(gateway.app) as client:
        response=client.post('/internal/proxy',json={'ticket':d['ticket'],'method':'HEAD','viewer':'a'*64,'ua':'Player','ip':'ip'},headers={'X-JW-Resolver':'s'*40})
        assert response.status_code==200 and not response.content
        assert response.headers['X-JW-Source-Length']=='80009050' and 'content-range' not in response.headers
