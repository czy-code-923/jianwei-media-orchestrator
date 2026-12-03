import uuid
import httpx,pytest
from fastapi.testclient import TestClient
from psycopg.types.json import Jsonb
from orchestrator import db,gateway,stream_proxy,api,cloud_login,cloud
from orchestrator.security import seal,unseal
from test_workflow import isolated
from test_sources_and_retention import source
from test_automation import resource

def setup_proxy(monkeypatch):
    cid=source('openlist');db.save_setting('gateway_secret',seal({'token':'s'*40}))
    with db.tx() as c:c.execute('UPDATE connectors SET config=%s WHERE id=%s',(Jsonb({'root':'/drive','stream_proxy_enabled':True,'play_max_concurrent':2,'play_max_starts':20,'provider_capabilities':{'only_proxy':True}}),cid))
    rid=resource('/drive/film.mp4',{'source':'tmdb','media_type':'movie','media_id':123},cid,mapped=True)
    class Cloud:
        def __init__(self,*a):pass
        def proxy_link(self,*a,**k):return {'url':'https://fixture.example/p/film.mp4?sign=private','headers':{'Authorization':'private-credential'},'host':'fixture.example','allow_private':False}
    monkeypatch.setattr(gateway,'OpenList',Cloud);monkeypatch.setattr(stream_proxy,'endpoint',lambda *a,**k:a[0])
    return cid,rid

def test_proxy_range_head_binding_revocation_and_secret_isolation(monkeypatch):
    cid,rid=setup_proxy(monkeypatch);calls=[];real=httpx.Client
    def upstream(r):
        calls.append(r)
        return httpx.Response(206,headers={'Content-Length':'1','Content-Range':'bytes 3-3/10','Content-Type':'video/mp4','Set-Cookie':'must-not-leak'},stream=httpx.ByteStream(b'' if r.method=='HEAD' else b'd'))
    monkeypatch.setattr(stream_proxy.httpx,'Client',lambda **k:real(transport=httpx.MockTransport(upstream)))
    headers={'X-JW-Resolver':'s'*40};body={'emby_item_id':'native','viewer':'a'*64,'ua':'Player','ip':'1.2.3.4','media_source_id':'version'}
    with TestClient(gateway.app) as client:
        data=client.post('/internal/resolve',json=body,headers=headers).json()
        assert data['mode']=='proxy' and 'url' not in data and 'private' not in str(data)
        p={'ticket':data['ticket'],'viewer':body['viewer'],'ua':body['ua'],'ip':body['ip'],'range':'bytes=3-3'}
        assert client.post('/internal/proxy',json=p).status_code==403
        assert client.post('/internal/proxy',json=p|{'viewer':'b'*64},headers=headers).status_code==403
        response=client.post('/internal/proxy',json=p,headers=headers)
        assert response.status_code==206 and response.content==b'd' and response.headers['content-range']=='bytes 3-3/10'
        assert 'set-cookie' not in response.headers and 'private-credential' not in str(response.headers)
        assert calls[-1].headers['Authorization']=='private-credential' and calls[-1].headers['Range']=='bytes=3-3'
        response=client.post('/internal/proxy',json=p|{'method':'HEAD'},headers=headers)
        assert response.status_code==206 and not response.content and response.headers['X-JW-Source-Length']=='1'
        assert client.post('/internal/proxy',json=p|{'range':'bytes=0-1,5-9'},headers=headers).status_code==416
        with db.tx() as c:
            assert c.execute('SELECT count(*) AS n FROM proxy_transfers').fetchone()['n']==0
            c.execute("UPDATE connectors SET config=config||'{\"stream_proxy_enabled\":false}' WHERE id=%s",(cid,))
        assert client.post('/internal/proxy',json=p,headers=headers).status_code==409
        assert client.post('/internal/resolve',json=body,headers=headers).status_code==409

def test_proxy_capacity_and_mapping_change_are_enforced(monkeypatch):
    cid,rid=setup_proxy(monkeypatch)
    data=gateway.choose('native','Player','ip','a'*64,media_source_id='version',delivery=True)
    body=stream_proxy.Request(ticket=data['ticket'],viewer='a'*64,ua='Player',ip='ip')
    with db.tx() as c:
        for _ in range(2):c.execute("INSERT INTO proxy_transfers(id,connector_id,viewer,expires_at) VALUES(%s,%s,'x',now()+interval '1 minute')",(uuid.uuid4(),cid))
    with pytest.raises(Exception) as e:stream_proxy.response(body)
    assert e.value.status_code==429
    with db.tx() as c:c.execute('DELETE FROM proxy_transfers');c.execute('UPDATE resources SET mapping_version=mapping_version+1 WHERE id=%s',(rid,))
    with pytest.raises(Exception) as e:stream_proxy.response(body)
    assert e.value.status_code==409

def test_cookie_guide_never_reads_existing_credentials_and_preserves_driver(monkeypatch):
    cid=source('openlist');saved=[]
    with db.tx() as c:c.execute('UPDATE connectors SET config=%s WHERE id=%s',(Jsonb({'root':'/quark','managed_cloud':True,'driver':'Quark','read_only':False}),cid))
    class Control:
        def __enter__(self):return self
        def __exit__(self,*a):pass
        def drivers(self):return {'Quark':{'additional':[{'name':'cookie','required':True},{'name':'root_folder_id'}]}}
        def storages(self):return [{'mount_path':'/quark','addition':'{"cookie":"private-never-return"}','status':'work'}]
    monkeypatch.setattr(cloud,'Control',Control);monkeypatch.setattr(cloud,'save',lambda body:saved.append(body) or {'ok':True})
    api.app.dependency_overrides[api.admin]=lambda:None
    try:
        with TestClient(api.app) as client:
            h={'X-JW-Intent':'admin'};g=client.get('/api/cloud/accounts/'+cid+'/authorization').json()
            assert g['login_url']=='https://pan.quark.cn/' and not g['read_only'] and [f['name'] for f in g['fields']]==['cookie']
            assert client.post('/api/cloud/accounts/'+cid+'/credentials',json={'addition':{'cookie':'test-secret'}},headers=h).status_code==200
            assert saved[0]['driver']=='Quark' and saved[0]['mount_path']=='/quark' and saved[0]['addition']['cookie']=='test-secret'
            assert client.post('/api/cloud/accounts/'+cid+'/credentials',json={'addition':{'root_folder_id':'0'}},headers=h).status_code==400
    finally:api.app.dependency_overrides.clear()

def test_proxy_switch_updates_native_storage_and_keeps_credentials(monkeypatch):
    cid=source('openlist');calls=[]
    with db.tx() as c:c.execute('UPDATE connectors SET config=%s WHERE id=%s',(Jsonb({'managed_cloud':True,'root':'/quark','provider_capabilities':{}}),cid))
    storage={'id':1,'mount_path':'/quark','driver':'Quark','addition':'{"cookie":"private"}','web_proxy':False,'proxy_range':True,'status':'work'}
    class Control:
        def __enter__(self):return self
        def __exit__(self,*a):pass
        def storages(self):return [storage]
        def call(self,*a,**k):calls.append(k['json']);storage.update(k['json'])
    monkeypatch.setattr(cloud,'Control',Control)
    cloud.sync_stream_proxy(cid,True)
    assert storage['web_proxy'] and storage['addition']=='{"cookie":"private"}' and storage['proxy_range']
    cloud.sync_stream_proxy(cid,False)
    assert not storage['web_proxy'] and 'status' not in calls[0]
