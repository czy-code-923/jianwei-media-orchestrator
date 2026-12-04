import os,time,uuid
from pathlib import Path
import pytest
from fastapi import HTTPException
from fastapi.testclient import TestClient
from psycopg.types.json import Jsonb
from orchestrator import api,db,config,seed_sources,workflow
from test_workflow import isolated,IDENT
from test_sources_and_retention import source

def fixture(monkeypatch):
    cid=source('qbittorrent');cloud=source('openlist')
    job=workflow.create_job('owned fixture',IDENT,{'mode':'upload_then_delete','delete_after_upload':True})
    folder=config.ROOT/'downloads'/str(job['id']);folder.mkdir();path=folder/'owned.mp4';path.write_bytes(b'original');os.utime(path,(time.time()-60,)*2)
    meta=config.ROOT/'metadata';meta.mkdir();stream=config.ROOT/'fixture.strm';stream.write_text('fixture')
    rid=uuid.uuid4()
    with db.tx() as c:
        c.execute("INSERT INTO resources(id,connector_id,asset_key,path,size,emby_item_id,verified_at,labels) VALUES(%s,%s,'fixture','/cloud/file.mp4',8,'native',now(),%s)",(rid,cloud,Jsonb({'library_path':str(stream),'metadata_path':str(meta)})))
        c.execute("UPDATE jobs SET state='completed',context=%s WHERE id=%s",(Jsonb({'seeding':True,'files':[{'source':str(path),'id':str(rid)}]}),job['id']))
        job=c.execute('SELECT * FROM jobs WHERE id=%s',(job['id'],)).fetchone();row=c.execute('SELECT * FROM connectors WHERE id=%s',(cid,)).fetchone()
    torrent={'hash':'a'*40,'name':'owned fixture','tags':'jw-'+str(job['id']),'save_path':str(folder),'progress':1,'state':'stoppedUP'}
    class QB:
        items=[torrent]
        calls=[]
        def stop(self,h):self.calls.append('stop')
        def api(self,method,path,**kw):
            self.calls.append((method,path,kw))
            if path=='torrents/delete':
                assert kw['data']['deleteFiles']=='false';self.items=[]
            return type('Response',(),{'json':lambda response:self.items})()
    qb=QB();monkeypatch.setattr(seed_sources,'adapter',lambda r:qb)
    class Cloud:
        def __init__(self,*a):pass
        def stat(self,*a):return {'size':8}
    monkeypatch.setattr(seed_sources,'OpenList',Cloud)
    return row,torrent,path,job,rid,qb

def current(jid):
    with db.tx() as c:return c.execute('SELECT * FROM jobs WHERE id=%s',(jid,)).fetchone()

def test_delete_keep_is_explicit_and_survives_global_cleanup_toggle(monkeypatch):
    row,t,path,job,rid,qb=fixture(monkeypatch)
    db.save_setting('policy',{'seed_enabled':False,'retain_seeding':False})
    seed_sources.request(row,t,'keep');assert seed_sources.one() and path.exists() and not qb.items
    assert seed_sources.effective(current(job['id']))['retain_source']

def test_manual_full_delete_removes_only_owned_local_sources(monkeypatch):
    row,t,path,job,rid,qb=fixture(monkeypatch)
    seed_sources.request(row,t,'all');assert seed_sources.one() and not path.exists() and not qb.items
    with db.tx() as c:
        assert c.execute('SELECT available FROM resources WHERE id=%s',(rid,)).fetchone()['available']
        result=c.execute('SELECT * FROM download_deletions').fetchone();assert result['state']=='completed' and result['proof']['files']

def test_auto_cleanup_requires_off_flags_and_fresh_primary_proof(monkeypatch):
    row,t,path,job,rid,qb=fixture(monkeypatch)
    assert seed_sources.request(row,t,'auto') is None
    seed_sources.set_policy(t,False,False)
    seed_sources.request(row,t,'auto');assert seed_sources.one() and not path.exists()
    with db.tx() as c:assert c.execute('SELECT proof FROM download_deletions').fetchone()['proof']['files'][0]['remote_verified']

def test_failed_remote_check_and_hardlinks_never_detach_or_delete(monkeypatch):
    row,t,path,job,rid,qb=fixture(monkeypatch);seed_sources.set_policy(t,False,False)
    monkeypatch.setattr(seed_sources.OpenList,'stat',lambda *a:{'size':1})
    seed_sources.request(row,t,'auto');seed_sources.one();assert path.exists() and qb.items
    with db.tx() as c:assert c.execute('SELECT state FROM download_deletions').fetchone()['state']=='failed'
    other=config.ROOT/'shared';os.link(path,other)
    seed_sources.request(row,t,'all');seed_sources.one();assert path.exists() and other.exists() and qb.items

def test_active_task_cannot_be_detached_then_silently_redownload(monkeypatch):
    row,t,path,job,rid,qb=fixture(monkeypatch)
    with db.tx() as c:c.execute("UPDATE jobs SET state='downloading' WHERE id=%s",(job['id'],))
    for mode in ['keep','all']:
        with pytest.raises(HTTPException):seed_sources.request(row,t,mode)
    assert path.exists() and qb.items

def test_crash_after_detach_recovers_from_durable_file_plan(monkeypatch):
    row,t,path,job,rid,qb=fixture(monkeypatch);seed_sources.request(row,t,'all')
    real=Path.unlink
    class Crash(BaseException):pass
    def crash(p,*a,**kw):
        if p==path:raise Crash()
        return real(p,*a,**kw)
    monkeypatch.setattr(Path,'unlink',crash)
    with pytest.raises(Crash):seed_sources.one()
    assert path.exists() and not qb.items
    with db.tx() as c:
        task=c.execute('SELECT * FROM download_deletions').fetchone();assert task['state']=='detached' and task['proof']['files']
        c.execute("UPDATE download_deletions SET lease_until=now()-interval '1 second'")
    monkeypatch.setattr(Path,'unlink',real);assert seed_sources.one() and not path.exists()

def test_retention_patch_preserves_storage_settings_and_rejects_non_boolean(monkeypatch):
    monkeypatch.setitem(api.app.dependency_overrides,api.admin,lambda:True)
    db.save_setting('policy',{'mode':'upload_then_delete','min_free_gb':77,'seed_enabled':False,'retain_seeding':True})
    with TestClient(api.app) as client:
        assert client.put('/api/settings',json={'policy':{'retain_seeding':False}},headers={'Origin':'http://127.0.0.1:13100','X-JW-Intent':'admin'}).status_code==200
        saved=db.setting('policy');assert saved['min_free_gb']==77 and not saved['retain_seeding'] and saved['delete_after_upload']
        assert client.put('/api/settings',json={'policy':{'retain_seeding':'no'}},headers={'Origin':'http://127.0.0.1:13100','X-JW-Intent':'admin'}).status_code==400

def test_global_retention_change_before_detach_vetoes_automatic_cleanup(monkeypatch):
    row,t,path,job,rid,qb=fixture(monkeypatch)
    db.save_setting('policy',{'seed_enabled':False,'retain_seeding':False})
    seed_sources.request(row,t,'auto')
    def change_policy(*a):
        db.save_setting('policy',{'seed_enabled':False,'retain_seeding':True})
        return {'size':8}
    monkeypatch.setattr(seed_sources.OpenList,'stat',change_policy)
    seed_sources.one();assert path.exists() and qb.items
    with db.tx() as c:assert c.execute('SELECT state FROM download_deletions').fetchone()['state']=='failed'
