import time,uuid
import pytest
from fastapi.testclient import TestClient
from psycopg.types.json import Jsonb
from orchestrator import db,api,workflow,media,naming,automation,sources,recognition
from orchestrator.security import password_hash
from test_workflow import isolated,IDENT

def test_batch_purge_requires_confirmation_and_preserves_resources():
    api.app.dependency_overrides[api.admin]=lambda:None
    try:
        job=workflow.create_job('fixture',IDENT);rid=uuid.uuid4()
        with db.tx() as c:
            c.execute("UPDATE jobs SET state='cancelled',archived_at=now() WHERE id=%s",(job['id'],))
            c.execute("INSERT INTO resources(id,asset_key,path,size) VALUES(%s,'asset','/cloud/file',1)",(rid,))
        with TestClient(api.app) as client:
            body={'ids':[str(job['id'])],'action':'purge'};headers={'X-JW-Intent':'admin'}
            assert client.post('/api/batch/jobs',json=body,headers=headers).status_code==400
            result=client.post('/api/batch/jobs',json=body|{'confirm':'清理记录'},headers=headers)
            assert result.status_code==200 and result.json()['submitted']==1
        with db.tx() as c:assert c.execute('SELECT count(*) AS n FROM resources').fetchone()['n']==1
    finally:api.app.dependency_overrides.clear()

@pytest.mark.parametrize('path,season,episode',[
 ('/cloud/日番/作品/第2期/作品 第十二話.mkv',2,12),
 ('/cloud/韩剧/작품/시즌 2/작품 제12화.mkv',2,12),
 ('/cloud/TV/Series/Season 02/Series.S02E12.mkv',2,12),
 ('/cloud/国漫/作品/第一季/作品 第一百六十九集.mkv',1,169),
 ('/cloud/TV/作品/Season ０２/作品.S０２E１２.mkv',2,12)])
def test_multilingual_path_recognition(path,season,episode):
    result=naming.parse(path)
    assert result['season']==season and result['episode']==episode,result
    assert naming.standard_name({'_title':'作品'},IDENT|{'media_type':'tv','season':season,'episode':episode},path).startswith('作品 - S%02dE%02d'%(season,episode))

def test_automatic_batch_does_not_loop_on_ambiguous_filename():
    db.save_setting('system',{'paused':False});db.save_setting('automation',{'auto_import':True})
    rid=uuid.uuid4();cid=uuid.uuid4()
    with db.tx() as c:
        c.execute("INSERT INTO connectors(id,kind,name,enabled) VALUES(%s,'openlist','fixture',true)",(cid,))
        c.execute("INSERT INTO resources(id,connector_id,path,size,asset_key) VALUES(%s,%s,'/cloud/1234567890123456.mp4',10,'unknown')",(rid,cid))
    assert automation.one() and recognition.one()
    db.save_setting('automation_last_submit',0)
    assert not automation.one()
    with db.tx() as c:
        assert c.execute('SELECT count(*) AS n FROM jobs').fetchone()['n']==0
        assert c.execute("SELECT count(*) AS n FROM audit WHERE category='recognition_manual'").fetchone()['n']==1

def test_rss_and_api_source_clocks_are_independent(monkeypatch):
    calls=[]
    class Adapter:
        def __init__(self,row):self.row=row
        def search(self,*args):calls.append(self.row['kind']);return [{'id':'cached'}]
    monkeypatch.setattr(sources,'adapter',Adapter)
    rss={'id':uuid.uuid4(),'kind':'rss'};token={'id':uuid.uuid4(),'kind':'mteam'}
    for row in (rss,token):
        assert sources.query(row,IDENT,'fixture',{'rss_interval_seconds':600,'api_interval_seconds':21600})
        assert sources.query(row,IDENT,'fixture',{'rss_interval_seconds':600,'api_interval_seconds':21600})
    assert calls==['rss','mteam']
    with db.tx() as c:
        c.execute("UPDATE source_search_cache SET expires_at=now()-interval '1 second' WHERE key=%s",(sources.digest('source-poll:'+str(rss['id'])+':rss'),))
    sources.query(rss,IDENT,'other fixture',{});sources.query(token,IDENT,'fixture',{})
    assert calls==['rss','mteam','rss']

def test_independent_backup_admin_password_change_and_revocation():
    db.save_setting('admin_username','owner');original=password_hash('OwnerFixturePassword!');db.save_setting('admin_hash',original)
    with db.tx() as c:c.execute('INSERT INTO administrators(username,password_hash) VALUES(%s,%s)',('backup',password_hash('BackupFixturePassword!')))
    with TestClient(api.app) as client:
        h={'X-JW-Intent':'admin'}
        assert client.post('/api/login',json={'username':'backup','password':'BackupFixturePassword!'},headers=h).status_code==200
        assert client.get('/api/security').json()['username']=='backup'
        assert client.put('/api/security/account',json={'username':'backup','password':'OwnerFixturePassword!','new_password':'ChangedFixturePassword!'},headers=h).status_code==403
        assert client.put('/api/security/account',json={'username':'backup','password':'BackupFixturePassword!','new_password':'ChangedFixturePassword!'},headers=h).status_code==200
        assert db.setting('admin_hash')==original
        assert client.post('/api/login',json={'username':'backup','password':'ChangedFixturePassword!'},headers=h).status_code==200
        with db.tx() as c:c.execute("UPDATE administrators SET enabled=false WHERE username='backup'")
        assert client.get('/api/security').status_code==401

def test_waiting_download_resumes_after_runtime_budget_increase(monkeypatch):
    from test_sources_and_retention import source,candidate
    sid=source();source('qbittorrent');source('emby')
    called=[]
    class Qb:
        def find(self,*a):return []
        def api(self,*a,**kw):return type('Response',(),{'json':lambda s:[{'state':'downloading'},{'state':'stoppedDL'},{'state':'queuedDL'}]})()
        def add(self,*a):called.append(a)
    class Site:
        def torrent(self,*a):return b'd4:infod6:lengthi100e4:name1:xee'
    monkeypatch.setattr(workflow,'adapter',lambda row:Qb() if row['kind']=='qbittorrent' else Site())
    job=workflow.create_job('fixture',IDENT,{'mode':'local','min_free_gb':5})
    with db.tx() as c:c.execute("UPDATE jobs SET state='downloading',context=%s WHERE id=%s",(Jsonb({'candidate':candidate(sid)}),job['id']))
    db.save_setting('automation',{'max_downloads':1})
    assert workflow.work_once('budget-test') and not called
    with db.tx() as c:waiting=c.execute('SELECT * FROM jobs WHERE id=%s',(job['id'],)).fetchone()
    assert waiting['state']=='downloading' and waiting['attempt']==0 and '空闲槽位' in waiting['last_error']
    api.app.dependency_overrides[api.admin]=lambda:None
    try:
        with TestClient(api.app) as client:
            response=client.put('/api/automation',json={'max_downloads':2},headers={'X-JW-Intent':'admin'})
            assert response.status_code==200
    finally:api.app.dependency_overrides.clear()
    assert workflow.work_once('budget-test') and len(called)==1

def test_disposable_download_cleanup_retains_seeding_and_requires_all_proofs(tmp_path,monkeypatch):
    import os
    from orchestrator import download_cleanup
    job=workflow.create_job('fixture',IDENT,{'retain_seeding':False});folder=tmp_path/'downloads'/str(job['id']);folder.mkdir();path=folder/'file.mp4';path.write_bytes(b'valid');old=time.time()-120;os.utime(path,(old,old))
    rid=uuid.uuid4();cid=uuid.uuid4();library=tmp_path/'file.strm';library.write_text('fixture');metadata=tmp_path/'meta';metadata.mkdir()
    with db.tx() as c:
        c.execute("INSERT INTO connectors(id,kind,name,enabled) VALUES(%s,'openlist','fixture',true)",(cid,))
        c.execute("INSERT INTO resources(id,connector_id,asset_key,path,size,emby_item_id,verified_at,labels) VALUES(%s,%s,'fixture','/file.mp4',5,'13',now(),%s)",(rid,cid,Jsonb({'library_path':str(library),'metadata_path':str(metadata)})))
    class Cloud:
        def __init__(self,*a):pass
        def stat(self,*a):return {'size':5}
    monkeypatch.setattr(download_cleanup,'OpenList',Cloud)
    entry={'source':str(path),'id':rid}
    job['context']['seeding']=True
    assert download_cleanup.one_file(job,entry)=='retained_seeding_source' and path.exists()
    job['context']['seeding']=False
    assert download_cleanup.one_file(job,entry)=='deleted' and not path.exists()
    with db.tx() as c:assert c.execute('SELECT state FROM cleanup_receipts').fetchone()['state']=='deleted'

def test_failed_auto_match_backs_off_instead_of_creating_a_batch_each_minute(monkeypatch):
    db.save_setting('system',{'paused':False});db.save_setting('automation',{'auto_import':True})
    rid=uuid.uuid4();cid=uuid.uuid4()
    with db.tx() as c:
        c.execute("INSERT INTO connectors(id,kind,name,enabled) VALUES(%s,'openlist','fixture',true)",(cid,))
        c.execute("INSERT INTO resources(id,connector_id,path,size,asset_key) VALUES(%s,%s,'/cloud/fixture.mp4',10,'unknown')",(rid,cid))
    def fail(*a):raise ValueError('fixture unavailable')
    monkeypatch.setattr(recognition,'identify',fail)
    assert automation.one() and recognition.one()
    db.save_setting('automation_last_submit',0)
    assert not automation.one()

def test_task_failure_alert_goes_to_private_admin_and_is_not_repeated(monkeypatch):
    from orchestrator import notifications
    from orchestrator.security import seal
    db.save_setting('automation',{'alert_enabled':True,'admin_chat_id':'123456789'})
    db.save_setting('notification_secret',seal({'token':'fixture-private-token'}))
    job=workflow.create_job('fixture',IDENT,{})
    with db.tx() as c:c.execute("UPDATE jobs SET last_error='fixture task failed' WHERE id=%s",(job['id'],))
    db.audit('task_error','fixture task failed',str(job['id']))
    sent=[];monkeypatch.setattr(notifications,'bot_call',lambda token,method,body:sent.append(body))
    assert automation.alert_one() and sent[0]['chat_id']=='123456789'
    assert not automation.alert_one() and len(sent)==1
