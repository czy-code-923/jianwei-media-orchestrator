import json
from contextlib import contextmanager
import pytest
from orchestrator import db,adapters,feeds,drive_capabilities
from test_workflow import isolated
from test_dec07_features import account


def test_expired_cookie_marks_authorization_without_deleting_media(monkeypatch):
    row=account()
    monkeypatch.setattr(feeds,'driver_addition',lambda _: {'cookie':'fixture=1'})
    class Response:
        status_code=200
        def json(self):return {'state':False,'errno':990001}
    class Client:
        def request(self,*args,**kw):return Response()
    @contextmanager
    def client():yield Client()
    monkeypatch.setattr('orchestrator.network_pool.provider_client',client)
    with pytest.raises(adapters.CloudAuthorizationExpired):
        feeds.Share115(row).request('GET','/files')
    with db.tx() as c:current=c.execute('SELECT * FROM connectors WHERE id=%s',(row['id'],)).fetchone()
    assert current['enabled'] and current['circuit_until']
    assert current['health']['ok'] is False and current['health']['authorization_required']
    # An OpenList cached "work" status is not proof that the provider is logged in.
    shown=drive_capabilities.present(current,native={'status':'work'})
    assert shown['connection']=='authorization_required' and shown['state']=='off'


def test_managed_115_connection_test_does_not_accept_cached_directory(monkeypatch):
    row=account();row['config']['managed_cloud']=True
    monkeypatch.setattr(adapters,'endpoint',lambda url,*args:url)
    calls=[]
    class Share:
        def __init__(self,*args):pass
        def request(self,method,path,**kw):
            calls.append((method,path,kw['params']['limit']))
            return {'state':True,'data':[]}
    monkeypatch.setattr(feeds,'Share115',Share)
    monkeypatch.setattr(adapters.OpenList,'list',lambda *args:pytest.fail('cached list is not an authorization test'))
    result=adapters.OpenList(row).test()
    assert result['ok'] and result['authorization_required'] is False
    assert calls==[('GET','/files',1)]
