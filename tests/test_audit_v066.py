import uuid
from pathlib import Path
import pytest
from fastapi.testclient import TestClient
from psycopg.types.json import Jsonb
from orchestrator import db,libraries,gateway,scheduling
from orchestrator.security import seal
from test_workflow import isolated

def test_proxy_only_drive_cannot_issue_302_or_consume_slots():
    cid=uuid.uuid4()
    with db.tx() as c:
        c.execute("INSERT INTO connectors(id,kind,name,enabled,config,secret) VALUES(%s,'openlist','Proxy drive',true,%s,%s)",(cid,Jsonb({'url':'https://drive.example','root':'/google','redirect_compatible':True,'provider_capabilities':{'only_proxy':True}}),seal({})))
        c.execute("INSERT INTO resources(id,connector_id,asset_key,path,size,emby_item_id) VALUES(%s,%s,'fixture','/google/file.mp4',100,'film')",(uuid.uuid4(),cid))
    with pytest.raises(Exception) as err:gateway.choose('film','test','127.0.0.1','f'*64)
    assert getattr(err.value,'status_code',None)==409
    with db.tx() as c:assert c.execute('SELECT count(*) AS n FROM playback_leases').fetchone()['n']==0

def test_remove_drive_with_live_stream_does_not_unmount(monkeypatch):
    from orchestrator.api import app
    from orchestrator import cloud
    cid=uuid.uuid4()
    with db.tx() as c:
        c.execute("INSERT INTO connectors(id,kind,name,enabled,config,secret) VALUES(%s,'openlist','Active',true,%s,%s)",(cid,Jsonb({'root':'/drive','managed_cloud':True}),seal({})))
        c.execute("INSERT INTO playback_leases(viewer,item_id,connector_id,expires_at) VALUES('viewer','film',%s,now()+interval '1 minute')",(cid,))
    monkeypatch.setattr(cloud,'Control',lambda:pytest.fail('Must not unmount a playing drive'))
    response=TestClient(app).post('/api/connectors/'+str(cid)+'/delete',headers={'X-Test-Auth':'admin'},json={'confirm':True})
    assert response.status_code in (401,403,409)
    # Exercise the real authenticated API through the standard disposable fixture.
    from orchestrator.api import admin
    app.dependency_overrides[admin]=lambda:True
    try:
        response=TestClient(app).post('/api/connectors/'+str(cid)+'/delete',headers={'X-JW-Intent':'admin'},json={'confirm':True})
        assert response.status_code==409
    finally:app.dependency_overrides.clear()

def test_category_order_and_provider_defaults():
    assert [x['name'] for x in libraries.definitions()][:6]==['华语电影','国产剧','国漫','欧美电影','欧美剧','韩剧']
    assert scheduling.profile('PikPak')['provider']=='pikpak'
    assert scheduling.defaults({'driver':'GoogleDrive'})['redirect_compatible'] is False
