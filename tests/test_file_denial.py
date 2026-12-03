import pytest
from orchestrator import db,gateway,adapters
from test_workflow import isolated
from test_automation import resource
from test_sources_and_retention import source

def test_file_denial_is_cached_without_circuiting_other_files(monkeypatch):
    cid=source('openlist',root='/drive',redirect_compatible=True,delivery_mode='direct',play_max_concurrent=5)
    resource('/drive/restricted.mkv',{'source':'tmdb','media_id':123,'media_type':'movie'},cid,mapped=True)
    rid=resource('/drive/good.mkv',{'source':'tmdb','media_id':124,'media_type':'movie'},cid,mapped=True)
    with db.tx() as c:c.execute("UPDATE resources SET emby_item_id='other' WHERE id=%s",(rid,))
    calls=[]
    class Cloud:
        def __init__(self,*a):pass
        def link(self,path,*a,**k):
            calls.append(path)
            if 'restricted' in path:raise adapters.DirectFileDenied()
            return 'https://example.com/good'
    monkeypatch.setattr(gateway,'OpenList',Cloud)
    monkeypatch.setattr(gateway,'verified_direct_url',lambda u,ua:u)
    for _ in range(2):
        with pytest.raises(Exception) as e:gateway.choose('native','Player','ip','a'*64,delivery=True)
        assert e.value.status_code==424
    assert calls==['/drive/restricted.mkv']
    assert gateway.choose('other','Player','ip','b'*64,delivery=True)['mode']=='redirect'
    with db.tx() as c:assert c.execute('SELECT circuit_until FROM connectors WHERE id=%s',(cid,)).fetchone()['circuit_until'] is None

def test_held_request_uses_advertised_waiting_stage_without_failure():
    from orchestrator import sync
    db.save_setting('request_dispatch',{'mode':'manual'})
    db.save_setting('sync_worker_stages',['waiting','cancelled'])
    with db.tx() as c:
        sync.ingest({'require_key':'held','revision':1,'status':'accepted','metadata_confirmed':True,'title':'fixture','source':'tmdb','media_id':123,'media_type':'movie'},c)
        assert c.execute('SELECT payload FROM outbox').fetchone()['payload']['stage']=='waiting'
