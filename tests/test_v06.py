import io,json,time,uuid
from pathlib import Path
import pytest
from PIL import Image
from fastapi.testclient import TestClient
from psycopg.types.json import Jsonb
from orchestrator import artwork,config,db,media,sync,workflow,providers
from orchestrator.adapters import account_slot,Deferred
from orchestrator.security import seal
from test_workflow import isolated,IDENT

def png(color='navy'):
    raw=io.BytesIO();Image.new('RGB',(200,120),color).save(raw,'PNG');return raw.getvalue()

def test_artwork_roles_and_real_frame_provenance(monkeypatch):
    ident={'source':'tmdb','media_id':1,'media_type':'tv','season':1,'episode':2}
    calls=[]
    def frame(entry,path):calls.append(entry);path.write_bytes(artwork.jpeg(png()));return True
    monkeypatch.setattr(artwork,'first_frame',frame)
    directory=artwork.prepare({'_title':'测试','_season':{'season_number':1,'episodes':[]}},ident,{'path':'/controlled/file'})
    info=json.loads((directory/'artwork.json').read_text())
    assert info['episode']['source']=='first_frame' and len(calls)==1
    for name in ['poster.jpg','backdrop.jpg','season01-poster.jpg','S01E0002.jpg']:
        with Image.open(directory/name) as image:assert image.format=='JPEG'
    artwork.prepare({'_title':'测试'},ident,{'path':'/controlled/file'})
    assert len(calls)==1 # Persisted artwork is reused, not downloaded each scan.

def test_role_specific_upload_includes_season_episode_and_backdrop(monkeypatch):
    ident={'source':'tmdb','media_id':1,'media_type':'tv','season':1,'episode':2}
    rid=uuid.uuid4()
    with db.tx() as c:c.execute('INSERT INTO resources(id,asset_key,path,size,identity,emby_item_id) VALUES(%s,%s,%s,10,%s,%s)',(rid,media.asset_key(ident),'/data/fixture',Jsonb(ident),'episode'))
    monkeypatch.setattr(artwork,'first_frame',lambda *a:False)
    monkeypatch.setattr(artwork,'require_primary',lambda *a:None)
    seen=[]
    class Response:
        def __init__(self,data):self.data=data
        def json(self):return self.data
    class Emby:
        def api(self,method,path,**kw):
            if path.endswith('/Seasons'):return Response({'Items':[{'Id':'season','IndexNumber':1}]})
            if path.endswith('/Images'):return Response([])
            if method=='GET':return Response({'Items':[{'Id':kw['params']['Ids'],'ImageTags':{}}]})
            seen.append(path);return Response({})
    artwork.sync(Emby(),'series',ident,[{'id':str(rid),'path':'/data/fixture'}],{'_title':'测试'},force=True)
    for item in ('series','season','episode'):
        for role in ('Primary','Thumb','Backdrop'):assert '/Items/'+item+'/Images/'+role+('/0' if role=='Backdrop' else '') in seen

def test_owned_readonly_native_images_update_ssd_without_upload_or_identity_change():
    owned=config.ROOT/'library'/'tv'/'fixture'/'episode-thumb.jpg';owned.parent.mkdir(parents=True);owned.write_bytes(artwork.jpeg(png()))
    replacement=config.ROOT/'staging'/'new.jpg';replacement.write_bytes(artwork.jpeg(png('teal')))
    calls=[]
    class Response:
        def __init__(self,data):self.data=data
        def json(self):return self.data
    class Emby:
        def api(self,method,path,**kw):
            calls.append((method,path))
            if path.endswith('/Images'):return Response([{'ImageType':'Primary','Path':'/media/jianwei/tv/fixture/episode-thumb.jpg'}])
            return Response({'Items':[{'ImageTags':{'Primary':'old'}}]})
    assert artwork.sync_item(Emby(),'65',{'Primary':replacement},force=True)==1
    assert owned.read_bytes()==replacement.read_bytes()
    assert not any(method=='POST' and '/Images/' in path for method,path in calls)
    assert ('POST','/Items/65/Refresh') in calls

def test_deleted_request_history_does_not_reappear_or_create_job():
    from orchestrator.api import app
    wire={'require_key':'fixture','revision':1,'status':'accepted','metadata_confirmed':True,'title':'fixture',**IDENT}
    with db.tx() as c:sync.ingest(wire,c)
    with db.tx() as c:
        row=c.execute('SELECT * FROM requests').fetchone();jid=row['job_id']
        c.execute("UPDATE jobs SET state='cancelled',archived_at=now() WHERE id=%s",(jid,))
    with TestClient(app) as client:
        h={'X-JW-Intent':'admin'};client.post('/api/login',headers=h,json={'username':'admin','password':(config.ROOT/'initial-admin.txt').read_text().strip()})
        assert client.get('/api/requests',headers=h).json()['items'][0]['task_state']=='cancelled'
        assert client.post('/api/requests/fixture/archive',headers=h,json={}).status_code==200
        assert client.delete('/api/jobs/'+str(jid),headers=h).status_code==409
        with db.tx() as c:c.execute('UPDATE outbox SET sent_at=now() WHERE job_id=%s',(jid,))
        assert client.delete('/api/jobs/'+str(jid),headers=h).status_code==200
        with db.tx() as c:sync.ingest(wire,c)
        assert client.get('/api/requests',headers=h).json()['total']==0
        deleted=client.get('/api/requests?archived=true&state=job_deleted',headers=h).json()
        assert deleted['total']==1 and deleted['items'][0]['job_record_state']=='cancelled'
        assert client.post('/api/requests/fixture/restore',headers=h,json={}).status_code==200
    with db.tx() as c:assert c.execute('SELECT count(*) AS n FROM jobs').fetchone()['n']==0

def test_playback_priority_shares_api_limit_and_defers_background():
    cid=uuid.uuid4();cfg={'url':'https://example.com','interval_seconds':1,'concurrency':1}
    with db.tx() as c:c.execute("INSERT INTO connectors(id,kind,name,enabled,config) VALUES(%s,'openlist','fixture',true,%s)",(cid,Jsonb(cfg)))
    row={'id':cid,'config':cfg}
    with account_slot(row,'link'):
        with pytest.raises(Deferred,match='播放直链'):
            with account_slot(row):pass
        with db.tx() as c:c.execute('UPDATE connectors SET next_allowed=now() WHERE id=%s',(cid,))
        with pytest.raises(Deferred,match='并发已满'):
            with account_slot(row,'link'):pass
    with db.tx() as c:
        assert not c.execute('SELECT 1 FROM account_waiters').fetchone()
        c.execute('UPDATE connectors SET next_allowed=now() WHERE id=%s',(cid,))
    with account_slot(row):pass

def test_public_catalog_sources_are_explicit_and_no_id_confusion(monkeypatch):
    providers.public_defaults();providers.public_defaults()
    with db.tx() as c:assert c.execute('SELECT count(*) AS n FROM connectors').fetchone()['n']==3
    monkeypatch.setattr(providers.Bangumi,'metadata',lambda *args:{'id':12,'_poster_url':'https://lain.bgm.tv/test.jpg','overview':'中文'})
    data=providers.supplement({'id':123,'title':'canonical'},IDENT|{'metadata_links':{'bangumi':12}})
    assert data['id']==123 and data['_supplemental_sources'][0]['id']=='12'
    assert providers.CATALOG['tvdb']['credentials'] and '并非普遍免费' in providers.CATALOG['tvdb']['license']

def test_rescrape_reuses_existing_strm_path_and_native_identity(monkeypatch):
    rid=uuid.uuid4();cid=uuid.uuid4();ident={'source':'tmdb','media_id':1,'media_type':'tv','season':1,'episode':166}
    from test_v05 import account
    cid=account();db.save_setting('gateway_secret',seal({'token':'x'*40}));monkeypatch.setattr(artwork,'first_frame',lambda *a:False)
    entry={'id':str(rid),'connector_id':str(cid),'path':'/drive/166 4K.mkv','name':'166 4K.S01E166.mkv','size':10}
    with db.tx() as c:c.execute('INSERT INTO resources(id,asset_key,path,size,identity,connector_id) VALUES(%s,%s,%s,10,%s,%s)',(rid,media.asset_key(ident),entry['path'],Jsonb(ident),cid))
    a=media.organize({'identity':ident,'title':'测试'},[entry],{'_title':'测试'})
    entry['name']='测试.S01E166.mkv'
    b=media.organize({'identity':ident,'title':'测试'},[entry],{'_title':'测试'})
    assert a==b and len(list((config.ROOT/'library').rglob('*.strm')))==1
