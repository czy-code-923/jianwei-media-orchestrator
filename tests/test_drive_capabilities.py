import json
from pathlib import Path
import httpx,pytest
from fastapi.testclient import TestClient
from psycopg.types.json import Jsonb
from orchestrator import adapters,api,cloud,cloud_checks,db,drive_capabilities as caps,gateway
from orchestrator.cloud_login import auth_schema
from orchestrator.security import account_path,GuardError,seal
from test_workflow import isolated
from test_sources_and_retention import source
from test_automation import resource

def test_driver_declarations_distinguish_variants_and_index_only():
    assert not caps.declaration('GoogleDrive',{'config':{'only_proxy':True}})['direct_candidate']
    assert caps.declaration('UC',{'config':{'only_proxy':True}})['write_declared']
    assert caps.declaration('UCTV',{'config':{'no_upload':True}})['read_only']
    assert caps.declaration('QuarkTV',{'config':{}})['direct_candidate']
    assert not caps.declaration('future',{'config':{'only_indices':True}})['proxy_candidate']

def test_native_authorization_overrides_stale_cached_directory_success():
    r={'config':{'driver':'GoogleDrive','stream_proxy_enabled':True},'enabled':True,'health':{'ok':True}}
    result=caps.present(r,{'config':{'only_proxy':True}},{'status':'invalid credential'})
    assert result['state']=='off' and result['connection']=='authorization_required'
    assert caps.present(r,{'config':{'only_proxy':True}},{'status':'work'})['state']=='proxy'
    r['config']={'redirect_compatible':True,'stream_proxy_enabled':True,'delivery_mode':'auto'}
    assert caps.present(r,native={'status':'work'})['state']=='both'
    r['config']['delivery_mode']='off'
    assert caps.present(r,native={'status':'work'})['state']=='off'

def test_provider_internal_paths_are_bound_to_selected_mount():
    assert account_path('/Quarktemp/05.mkv','/cloud-1')=='/cloud-1/Quarktemp/05.mkv'
    assert account_path('/cloud-1/Quarktemp/05.mkv','/cloud-1')=='/cloud-1/Quarktemp/05.mkv'
    for bad in ['/../secret','/a/../../x','https://example.com/s/file','/a\\b']:
        with pytest.raises(GuardError):account_path(bad,'/cloud-1')

def test_auth_methods_are_not_multiple_cookie_fields():
    schema=auth_schema({'additional':[{'name':'cookie','required':True},{'name':'qrcode_token'},{'name':'root_folder_id'}]},driver='Quark')
    assert schema['default_method']=='cookie' and schema['methods'][0]['fields']==['cookie']
    google=auth_schema({'additional':[{'name':'client_id'},{'name':'client_secret'},{'name':'refresh_token'}]},driver='GoogleDrive')
    assert google['default_method']=='token' and google['methods'][0]['fields']==['refresh_token']
    assert auth_schema({'additional':[{'name':'username'},{'name':'password'}]},driver='PikPak')['methods'][0]['fields']==['username','password']
    assert auth_schema({'additional':[{'name':'bduss'},{'name':'stoken'}]})['default_method']=='cookie_parts'

@pytest.mark.parametrize('vendor_headers',[{'Cookie':['private']},{'Authorization':['Bearer private']},{'Referer':['https://example.com']}])
def test_raw_provider_authorization_never_becomes_naked_redirect(monkeypatch,vendor_headers):
    monkeypatch.setattr(adapters,'endpoint',lambda x,*a:x)
    Client=httpx.Client;monkeypatch.setattr(adapters.httpx,'Client',lambda **k:Client(transport=httpx.MockTransport(lambda r:httpx.Response(403,content=b'denied'))))
    obj=adapters.OpenList({'id':'fixture','kind':'openlist','config':{'url':'https://openlist.example','root':'/drive','managed_cloud':True},'secret':seal({'token':'private-admin'})})
    calls=[]
    def reply(method,path,**kwargs):calls.append(path);return {'code':200,'data':{'url':'https://cdn.example/file','header':vendor_headers}}
    monkeypatch.setattr(obj,'json',reply)
    with pytest.raises(adapters.DirectFileDenied) as e:obj.link('/drive/a.mkv','Player')
    assert calls==['/api/fs/link'] and 'private' not in e.value.safe_message

def test_get_page_header_html_is_not_vendor_http_header_and_internal_proxy_is_rejected(monkeypatch):
    monkeypatch.setattr(adapters,'endpoint',lambda x,*a:x)
    obj=adapters.OpenList({'id':'fixture','kind':'openlist','config':{'url':'https://openlist.example','root':'/drive'},'secret':''})
    monkeypatch.setattr(obj,'json',lambda *a,**k:{'code':200,'data':{'raw_url':'https://cdn.example/file','header':'<meta name="viewport">'}})
    assert obj.link('/drive/a.mkv','Player')=='https://cdn.example/file'
    monkeypatch.setattr(obj,'json',lambda *a,**k:{'code':200,'data':{'raw_url':'https://openlist.example/p/file?sign=private'}})
    with pytest.raises(adapters.NeedsProxy):obj.link('/drive/a.mkv','Player')

def test_auto_fallback_keeps_one_start_and_one_viewer_lease(monkeypatch):
    cid=source('openlist');db.save_setting('gateway_secret',seal({'token':'s'*40}))
    with db.tx() as c:c.execute('UPDATE connectors SET config=%s WHERE id=%s',(Jsonb({'root':'/drive','delivery_mode':'auto','redirect_compatible':True,'stream_proxy_enabled':True,'play_max_concurrent':2,'play_max_starts':1}),cid))
    resource('/drive/film.mkv',{'source':'tmdb','media_id':123,'media_type':'movie'},cid,mapped=True)
    calls=[]
    class Cloud:
        def __init__(self,*a):pass
        def link(self,*a,**k):calls.append('direct');raise adapters.NeedsProxy('needs vendor header')
        def proxy_link(self,*a,**k):calls.append('proxy');return {'url':'https://example.com/p/file','headers':{'Authorization':'private'},'host':'example.com','allow_private':False}
    monkeypatch.setattr(gateway,'OpenList',Cloud)
    r=gateway.choose('native','Player','ip','a'*64,media_source_id='version',delivery=True)
    assert r['mode']=='proxy' and calls==['direct','proxy'] and 'private' not in str(r)
    assert gateway.choose('native','Player','ip','a'*64,media_source_id='version',delivery=True)['mode']=='proxy' and calls==['direct','proxy']
    with db.tx() as c:
        assert c.execute('SELECT count(*) AS n FROM playback_leases').fetchone()['n']==1
        assert c.execute('SELECT count(*) AS n FROM playback_starts').fetchone()['n']==1
        account=c.execute('SELECT * FROM connectors WHERE id=%s',(cid,)).fetchone()
        assert account['circuit_until'] is None and account['health']['direct_backoff_until']>0
        c.execute("UPDATE connectors SET config=config||'{\"delivery_mode\":\"off\"}' WHERE id=%s",(cid,))
    with pytest.raises(Exception) as e:gateway.choose('native','Player','ip','b'*64,delivery=True)
    assert e.value.status_code==409

def test_diagnostics_resolve_paths_and_keep_each_kind_receipt(monkeypatch):
    cid=source('openlist');paths=[]
    with db.tx() as c:c.execute('UPDATE connectors SET config=%s WHERE id=%s',(Jsonb({'root':'/cloud-1'}),cid))
    class Cloud:
        def __init__(self,*a):pass
        def link(self,path,*a):paths.append(path);raise adapters.NeedsProxy('Cookie header required')
        def proxy_link(self,path,*a):paths.append(path);return {'url':'https://example.com/p/file','headers':{}}
    monkeypatch.setattr(cloud_checks,'OpenList',Cloud)
    monkeypatch.setattr(cloud_checks,'http_probe',lambda *a,**k:{'range':True,'head':True,'direct_link':True})
    api.app.dependency_overrides[api.admin]=lambda:None
    try:
        with TestClient(api.app) as client:
            h={'X-JW-Intent':'admin'};url='/api/cloud/accounts/'+cid+'/probe'
            result=client.post(url,json={'path':'/Quarktemp/05.mkv','enable_redirect':True},headers=h).json()
            assert result['state']=='proxy_required' and not result['direct_link']
            assert client.post(url,json={'path':'/Quarktemp/05.mkv','kind':'proxy'},headers=h).json()['proxy_verified']
            with db.tx() as c:
                row=c.execute('SELECT * FROM connectors WHERE id=%s',(cid,)).fetchone()
                assert set(row['health']['playback_probes'])=={'proxy','playback'}
                assert not row['config'].get('redirect_compatible') and not row['config'].get('stream_proxy_enabled')
            assert paths==['/cloud-1/Quarktemp/05.mkv']*2
    finally:api.app.dependency_overrides.clear()

def test_tracker_catalog_contains_audiences_and_does_not_imply_native_api():
    data=json.loads((Path(__file__).parents[1]/'orchestrator/tracker_catalog.json').read_text(encoding='utf-8'))
    assert len(data['items'])>=500
    row=next(x for x in data['items'] if x['id']=='audiences')
    assert '观众' in row['aliases'] and row['homepage']=='https://audiences.me/'
    assert set(row)=={'id','name','homepage','language','type','aliases'}

@pytest.mark.parametrize('sticky_proxy',[False,True])
def test_every_direct_replica_precedes_any_proxy_even_with_affinity(monkeypatch,sticky_proxy):
    primary=source('openlist');backup=source('openlist');calls=[]
    for cid in [primary,backup]:
        with db.tx() as c:c.execute('UPDATE connectors SET config=%s WHERE id=%s',(Jsonb({'root':'/drive','delivery_mode':'auto','redirect_compatible':True,'stream_proxy_enabled':True,'weight':100 if cid==primary else 1,'play_max_starts':20}),cid))
        resource('/drive/file.mkv',{'source':'tmdb','media_type':'movie','media_id':123},cid,mapped=True)
    if sticky_proxy:
        assert gateway.reserve(primary,'native','a'*64,'version')
        with db.tx() as c:c.execute('UPDATE connectors SET health=%s WHERE id=%s',(Jsonb({'direct_backoff_until':9999999999}),primary))
    class Cloud:
        def __init__(self,r):self.cid=str(r['id'])
        def link(self,*a,**k):
            calls.append(('direct',self.cid))
            if self.cid==primary:raise adapters.NeedsProxy('header required')
            return 'https://example.com/file'
        def proxy_link(self,*a,**k):pytest.fail('healthy direct replica must precede proxy')
    monkeypatch.setattr(gateway,'OpenList',Cloud);monkeypatch.setattr(gateway,'endpoint',lambda x:x)
    Client=httpx.Client;monkeypatch.setattr(gateway.httpx,'Client',lambda **k:Client(transport=httpx.MockTransport(lambda r:httpx.Response(206,content=b'x'))))
    result=gateway.choose('native','UA','ip','a'*64,media_source_id='version',delivery=True)
    assert result['mode']=='redirect' and calls[-1]==('direct',backup)

def test_rate_limited_direct_account_is_not_retried_as_proxy(monkeypatch):
    first=source('openlist');second=source('openlist');calls=[];db.save_setting('gateway_secret',seal({'token':'s'*40}))
    for cid in [first,second]:
        with db.tx() as c:c.execute('UPDATE connectors SET config=%s WHERE id=%s',(Jsonb({'root':'/drive','delivery_mode':'auto' if cid==first else 'proxy','redirect_compatible':cid==first,'stream_proxy_enabled':True}),cid))
        resource('/drive/file.mkv',{'source':'tmdb','media_type':'movie','media_id':123},cid,mapped=True)
    class Cloud:
        def __init__(self,r):self.cid=str(r['id'])
        def link(self,*a,**k):calls.append(('direct',self.cid));raise adapters.UpstreamError('limited',429)
        def proxy_link(self,*a,**k):calls.append(('proxy',self.cid));return {'url':'https://example.com/p/file','headers':{},'host':'example.com','allow_private':False}
    monkeypatch.setattr(gateway,'OpenList',Cloud)
    assert gateway.choose('native','UA','ip','a'*64,media_source_id='version',delivery=True)['mode']=='proxy'
    assert calls==[('direct',first),('proxy',second)]


def test_directory_checks_and_transfer_failure_preserve_playback_receipts(monkeypatch):
    cid=source('openlist');proof={'state':'passed','range':True,'head':True,'size':100}
    with db.tx() as c:c.execute('UPDATE connectors SET health=%s WHERE id=%s',(Jsonb({'ok':True,'playback_probes':{'playback':proof}}),cid))
    class Directory:
        def test(self):return {'ok':True,'files':1}
    monkeypatch.setattr(api,'adapter',lambda row:Directory())
    assert api.test_connector(cid)['ok']
    with db.tx() as c:row=c.execute('SELECT * FROM connectors WHERE id=%s',(cid,)).fetchone()
    with pytest.raises(adapters.UpstreamError):
        with adapters.account_slot(row,'upload'):raise adapters.UpstreamError('Upload temporarily unavailable',503)
    class FailedDirectory:
        def test(self):raise adapters.UpstreamError('Directory temporarily unavailable',503)
    monkeypatch.setattr(api,'adapter',lambda row:FailedDirectory())
    with pytest.raises(Exception) as e:api.test_connector(cid)
    assert e.value.status_code==400
    with db.tx() as c:
        row=c.execute('SELECT health FROM connectors WHERE id=%s',(cid,)).fetchone()
        assert not row['health']['ok']
        assert row['health']['playback_probes']['playback']==proof
