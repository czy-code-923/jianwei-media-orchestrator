import uuid
import httpx,pytest
from psycopg.types.json import Jsonb
from orchestrator import db,adapters
from orchestrator.security import seal
from test_workflow import isolated

@pytest.mark.parametrize('confirmation_path',['/api/v2/integrations/media-worker/renew','/api/v2/integrations/media-playback-policy'])
def test_wrong_confirmation_never_opens_worker_circuit_or_stores_password(monkeypatch,confirmation_path):
    monkeypatch.setattr(adapters,'endpoint',lambda value,*args:value)
    sid=uuid.uuid4()
    with db.tx() as c:c.execute("INSERT INTO connectors(id,kind,name,enabled,config,secret) VALUES(%s,'twilight','fixture',true,%s,%s)",(sid,Jsonb({'url':'https://fixture.example','interval_seconds':1}),seal({'token':'scoped-fixture-key'})))
    row=db.connectors('twilight')[0];Client=httpx.Client
    def server(request):
        return httpx.Response(403 if request.url.path==confirmation_path else 200,json={'data':{'ok':True}})
    monkeypatch.setattr(adapters.httpx,'Client',lambda **kwargs:Client(transport=httpx.MockTransport(server),**kwargs))
    for _ in range(3):
        with db.tx() as c:c.execute('UPDATE connectors SET next_allowed=now() WHERE id=%s',(sid,))
        with pytest.raises(adapters.ConfirmationRejected):adapters.Twilight(row).api('POST',confirmation_path,json={'password':'wrong-current-fixture'},credential_confirmation=True)
    with db.tx() as c:
        fresh=c.execute('SELECT * FROM connectors WHERE id=%s',(sid,)).fetchone()
        assert fresh['failures']==0 and fresh['circuit_until'] is None and fresh['secret']==row['secret']
        assert 'wrong-current-fixture' not in str(fresh)
        c.execute('UPDATE connectors SET next_allowed=now() WHERE id=%s',(sid,))
    assert adapters.Twilight(row).api('GET','/api/v2/integrations/media-worker')['ok']
