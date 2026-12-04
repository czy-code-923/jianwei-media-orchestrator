import hashlib,os,time,uuid
import pytest
from pathlib import Path
from fastapi import HTTPException
from psycopg.types.json import Jsonb
from orchestrator import db,config,storage_inspection
from orchestrator.security import GuardError
from test_workflow import isolated
from test_sources_and_retention import source
from test_automation import resource

def fixture(monkeypatch):
    cid=source('openlist');target=source('openlist');tid=uuid.uuid4()
    folder=config.ROOT/'staging'/'replicas'/str(tid);folder.mkdir(parents=True)
    p=folder/'payload.part';p.write_bytes(b'owned completed replica payload');os.utime(p,(time.time()-60,time.time()-60))
    meta=config.ROOT/'metadata'/'fixture';meta.mkdir(parents=True)
    stream=config.ROOT/'library'/'fixture.strm';stream.parent.mkdir(exist_ok=True);stream.write_text('fixture')
    rid=resource('/drive/verified.mkv',account=cid,size=p.stat().st_size,mapped=True,labels={'library_path':str(stream),'metadata_path':str(meta)})
    with db.tx() as c:c.execute("INSERT INTO replica_tasks(id,source_id,target_id,state,context) VALUES(%s,%s,%s,'failed',%s)",(tid,rid,target,Jsonb({'local_sha256':hashlib.sha256(p.read_bytes()).hexdigest()})))
    class Cloud:
        def __init__(self,*a):pass
        def stat(self,path):return {'size':len(b'owned completed replica payload'),'is_dir':False}
    monkeypatch.setattr(storage_inspection,'OpenList',Cloud)
    return tid,p,rid

def test_failed_replica_cleanup_requires_primary_and_commits_receipt(monkeypatch):
    tid,p,rid=fixture(monkeypatch)
    result=storage_inspection.discard_failed(tid)
    assert result['deleted_bytes'] and not p.exists()
    with db.tx() as c:
        ctx=c.execute('SELECT context FROM replica_tasks WHERE id=%s',(tid,)).fetchone()['context']
        assert ctx['local_discarded'] and ctx['discard_proof']['primary_verified']
        assert c.execute('SELECT available FROM resources WHERE id=%s',(rid,)).fetchone()['available']

def test_cleanup_preserves_payload_for_active_tasks_and_unverified_primary(monkeypatch):
    tid,p,rid=fixture(monkeypatch)
    with db.tx() as c:c.execute("UPDATE replica_tasks SET lease_until=now()+interval '1 minute' WHERE id=%s",(tid,))
    with pytest.raises(HTTPException):storage_inspection.discard_failed(tid)
    assert p.exists()
    with db.tx() as c:
        c.execute('UPDATE replica_tasks SET lease_until=NULL WHERE id=%s',(tid,))
        c.execute('UPDATE resources SET available=false WHERE id=%s',(rid,))
    with pytest.raises(HTTPException):storage_inspection.discard_failed(tid)
    assert p.exists()

def test_cleanup_receipt_survives_an_interrupted_unlink(monkeypatch):
    tid,p,_=fixture(monkeypatch)
    def fail(*a,**k):raise OSError('injected unlink failure')
    monkeypatch.setattr(Path,'unlink',fail)
    with pytest.raises(OSError):storage_inspection.discard_failed(tid)
    assert p.exists()
    with db.tx() as c:assert c.execute('SELECT context FROM replica_tasks WHERE id=%s',(tid,)).fetchone()['context']['discard_proof']['sha256']
