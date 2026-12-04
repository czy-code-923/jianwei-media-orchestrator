import pytest
from fastapi.testclient import TestClient
from orchestrator import db,gateway,adapters
from orchestrator.security import seal
from test_workflow import isolated,IDENT
from test_sources_and_retention import source
from test_automation import resource


def versions():
    cid=source('openlist',root='/drive',redirect_compatible=True,play_max_concurrent=1,max_concurrent=1)
    primary=resource('/drive/primary.mkv',IDENT,cid,'a'*40,mapped=True)
    alternate=resource('/drive/alternate.mkv',IDENT,cid,'b'*40,mapped=True,size=98888781986)
    with db.tx() as c:c.execute("UPDATE resources SET emby_item_id='alternate-owner',emby_source_id='alternate-source' WHERE id=%s",(alternate,))
    return cid,primary,alternate


@pytest.mark.parametrize('event_subject',['native','alternate-owner'])
def test_selected_native_owner_preserves_group_lease_and_real_event_subject(monkeypatch,event_subject):
    cid,primary,alternate=versions();token='x'*40;viewer='a'*64;seen=[]
    db.save_setting('gateway_secret',seal({'token':token}))
    class Cloud:
        def __init__(self,*a):pass
        def link(self,path,*a,**kw):seen.append(path);return adapters.VerifiedMediaURL('https://cdn.example.test/movie.mkv')
    monkeypatch.setattr(gateway,'OpenList',Cloud)
    client=TestClient(gateway.app);headers={'X-JW-Resolver':token}
    payload={'emby_item_id':'native','source_item_id':'alternate-owner','media_source_id':'alternate-source','viewer':viewer,'ua':'Yamby'}
    assert client.post('/internal/resolve',json=payload).status_code==403
    response=client.post('/internal/resolve',json=payload,headers=headers)
    assert response.status_code==200 and response.json()['mode']=='redirect' and seen==['/drive/alternate.mkv']
    with db.tx() as c:
        lease=c.execute('SELECT item_id,media_source_id,state FROM playback_leases').fetchone()
        assert lease=={'item_id':'native','media_source_id':'alternate-source','state':'reserved'}
    assert client.post('/internal/playback',json={'viewer':viewer,'item_id':event_subject,'event':'start'},headers=headers).status_code==200
    with db.tx() as c:assert c.execute('SELECT state FROM playback_leases').fetchone()['state']=='playing'
    assert client.post('/internal/playback',json={'viewer':viewer,'item_id':event_subject,'event':'stop'},headers=headers).status_code==200
    with db.tx() as c:assert not c.execute('SELECT 1 FROM playback_leases').fetchone()


def test_owner_hint_requires_exact_source_and_does_not_guess_a_sibling():
    versions()
    with pytest.raises(Exception) as exc:gateway.choose('native','Yamby','ip',source_item_id='alternate-owner')
    assert exc.value.status_code==400
    with pytest.raises(Exception):gateway.choose('native','Yamby','ip',media_source_id='wrong',source_item_id='alternate-owner')
    with db.tx() as c:assert not c.execute('SELECT 1 FROM playback_leases').fetchone()


def test_switching_version_does_not_consume_second_single_account_slot():
    cid,primary,alternate=versions();viewer='a'*64
    assert gateway.reserve(cid,'native',viewer,'version',primary)
    assert gateway.reserve(cid,'native',viewer,'alternate-source',alternate)
    assert not gateway.reserve(cid,'native','b'*64,'alternate-source',alternate)
    with db.tx() as c:
        rows=c.execute('SELECT media_source_id FROM playback_leases').fetchall()
        assert rows==[{'media_source_id':'alternate-source'}]
