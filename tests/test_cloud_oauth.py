import time,uuid
from urllib.parse import urlsplit,parse_qs
from fastapi.testclient import TestClient
from orchestrator import db,config,cloud_oauth
from orchestrator.api import app
from orchestrator.security import unseal,seal
from test_workflow import isolated

HEADERS={'X-JW-Intent':'admin'}
CALLBACK='http://127.0.0.1:13000/api/v2/admin/media-manager/api/cloud/oauth/callback'

def login(client):
    assert client.post('/api/login',headers=HEADERS,json={'username':'admin','password':(config.ROOT/'initial-admin.txt').read_text().strip()}).status_code==200

def test_oauth_pkce_private_callback_and_single_exchange(monkeypatch):
    calls=[];saved=[];cid=uuid.uuid4()
    def request(method,url,**kw):
        calls.append((method,url,kw));return {'refresh_token':'private-refresh'},{}
    def save(body):saved.append(body);return {'stage':'ready','connector_id':str(cid),'ok':True}
    monkeypatch.setattr(cloud_oauth,'call',request);monkeypatch.setattr(cloud_oauth.cloud,'save',save)
    with TestClient(app) as client:
        login(client)
        body={'provider':'google','name':'Google','mount_path':'/google','client_id':'own-client','client_secret':'private-client-secret','callback_uri':CALLBACK}
        assert client.post('/api/cloud/oauth/start',headers=HEADERS,json=body|{'callback_uri':'https://evil.example/callback'}).status_code==400
        result=client.post('/api/cloud/oauth/start',headers=HEADERS,json=body).json()
        params=parse_qs(urlsplit(result['authorize_url']).query)
        assert params['code_challenge_method']==['S256'] and 'private-client-secret' not in str(result)
        sid=result['id'];key='cloud_oauth:'+sid
        assert unseal(db.setting(key))['client_secret']=='private-client-secret'
        assert client.get('/api/cloud/oauth/callback',params={'state':sid,'code':'authorization-code'}).status_code==200
        assert client.get('/api/cloud/oauth/callback',params={'state':sid,'code':'authorization-code'}).status_code==200
        assert len(calls)==1 and calls[0][2]['data']['code_verifier']
        assert saved[0]['addition']['refresh_token']=='private-refresh' and saved[0]['addition']['use_online_api'] is False
        assert client.post('/api/cloud/oauth/'+sid,headers=HEADERS,json={}).json()['state']=='ready'
        assert 'client_secret' not in unseal(db.setting(key))

def test_aliyun_qr_auto_mount_and_provider_cookies_stay_encrypted(monkeypatch):
    calls=[];saved=[]
    def request(method,url,**kw):
        calls.append((url,kw))
        if url.endswith('/requests'):return {'sid':'provider-session','text':'https://openapi.aliyundrive.com/oauth/qrcode/provider-session'},{'driver_txt':'alicloud_qr','server_use':'true'}
        if url.endswith('/status'):return {'status':'LoginSuccess'},{}
        assert kw['cookies']['server_use']=='true'
        return {'refresh_token':'private-aliyun-refresh'},{}
    monkeypatch.setattr(cloud_oauth,'call',request)
    monkeypatch.setattr(cloud_oauth.cloud,'save',lambda body:saved.append(body) or {'stage':'ready','connector_id':str(uuid.uuid4()),'ok':True})
    with TestClient(app) as client:
        login(client);body={'provider':'aliyun','name':'Ali','mount_path':'/ali','online_app':True}
        result=client.post('/api/cloud/oauth/start',headers=HEADERS,json=body).json();sid=result['id']
        assert result['image'].startswith('data:image/svg+xml;base64,')
        assert 'cookies' not in result
        response=client.post('/api/cloud/oauth/'+sid,headers=HEADERS,json={})
        assert response.json()['state']=='ready' and 'private-aliyun-refresh' not in response.text
        assert client.post('/api/cloud/oauth/'+sid,headers=HEADERS,json={}).json()['state']=='ready'
        assert len(calls)==3 and len(saved)==1
        assert saved[0]['driver']=='AliyundriveOpen' and saved[0]['addition']['remove_way']=='trash'

def test_oauth_requires_client_config_and_rejects_expired_state():
    with TestClient(app) as client:
        login(client)
        assert client.post('/api/cloud/oauth/start',headers=HEADERS,json={'provider':'google','name':'Google','mount_path':'/g','callback_uri':CALLBACK}).status_code==409
        sid=str(uuid.uuid4());db.save_setting('cloud_oauth:'+sid,seal({'provider':'google','state':'waiting','expires':time.time()-1}))
        assert client.get('/api/cloud/oauth/callback',params={'state':sid,'code':'unused'}).status_code==409
        assert client.post('/api/cloud/oauth/'+sid,headers=HEADERS,json={}).json()['state']=='expired'


def test_dynamic_driver_boolean_defaults_are_typed_before_mount(monkeypatch):
    import json
    from orchestrator import cloud,adapters
    rows=[]
    class Control:
        creds={'token':'private-control-token'}
        def __enter__(self):return self
        def __exit__(self,*args):pass
        def drivers(self):return {'GoogleDrive':{'config':{'only_proxy':True},'additional':[{'name':'refresh_token','type':'string','default':''},{'name':'use_online_api','type':'bool','default':'true'},{'name':'disable_disk_usage','type':'bool','default':'false'},{'name':'chunk_size','type':'number','default':'5'}]}}
        def storages(self):return rows
        def call(self,method,path,**kw):rows.append(kw['json']|{'id':1,'status':'work'})
    class Cloud:
        def __init__(self,row):pass
        def test(self):return {'ok':True}
    monkeypatch.setattr(cloud,'Control',Control);monkeypatch.setattr(adapters,'OpenList',Cloud)
    result=cloud.save({'driver':'GoogleDrive','name':'Google','mount_path':'/google','addition':{'refresh_token':'private-refresh'}})
    addition=json.loads(rows[0]['addition'])
    assert result['stage']=='ready' and addition['use_online_api'] is True and addition['disable_disk_usage'] is False and addition['chunk_size']==5
