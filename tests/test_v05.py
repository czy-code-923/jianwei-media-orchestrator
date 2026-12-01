import json,time,uuid
from pathlib import Path
import pytest
from fastapi.testclient import TestClient
from psycopg.types.json import Jsonb
from orchestrator import db,config,media,workflow,rss_rules,capacity,resource_delete
from orchestrator.security import seal,digest
from test_workflow import isolated

def account():
    cid=uuid.uuid4()
    with db.tx() as c:c.execute("INSERT INTO connectors(id,kind,name,enabled,config) VALUES(%s,'openlist','test',true,%s)",(cid,Jsonb({'root':'/drive','url':'https://example.com'})))
    return cid

def test_rss_explicit_identity_never_applies_to_other_titles_and_multiple_rules():
    a={'source':'tmdb','media_id':236534,'media_type':'tv','season':0,'episode_start':111,'episode_end':150}
    b={'source':'tmdb','media_id':223911,'media_type':'tv','season':1}
    feed={'kind':'rss','config':{'rules':[{'title':'牧神记','identity':a,'aliases':['Tales of Herding Gods']},{'title':'仙逆','identity':b,'aliases':['Renegade Immortal']}]}}
    assert rss_rules.match(feed,'Once Upon a Time in the West 1968 2160p')=={}
    assert rss_rules.match(feed,'牧神记 S01E110 2160p')=={}
    assert rss_rules.match(feed,'Tales of Herding Gods S01E111 2160p')=={'source':'tmdb','media_id':236534,'media_type':'tv','season':1,'episode':111}
    assert rss_rules.match(feed,'Renegade Immortal S01E170 2160p')['media_id']==223911
    assert rss_rules.match(feed,'仙逆 S02E170 2160p')=={}

def test_prepare_rss_rules_migrates_legacy_identity_using_verified_names(monkeypatch):
    ident={'source':'tmdb','media_id':1,'media_type':'tv','season':1}
    monkeypatch.setattr(media,'metadata',lambda *a,**kw:{'_title':'Fixture','_aliases':['Fixture English']})
    cfg=rss_rules.prepare({'identity':ident,'quality':'2160p'})
    assert 'identity' not in cfg and cfg['rules'][0]['title']=='Fixture'
    assert not rss_rules.match({'config':cfg},'Unrelated S01E01')
    assert rss_rules.match({'config':cfg},'Fixture English S01E01')['episode']==1

def test_rss_scan_discards_nonmatches_instead_of_persisting_unknowns(monkeypatch):
    from orchestrator import feeds
    fid=uuid.uuid4();ident={'source':'tmdb','media_id':1,'media_type':'tv','season':1}
    cfg={'rules':[{'title':'Fixture','identity':ident}]}
    with db.tx() as c:c.execute("INSERT INTO feeds(id,name,kind,secret,config) VALUES(%s,'test','rss',%s,%s)",(fid,seal({'url':'https://example.com/rss'}),Jsonb(cfg)))
    raw=b'<rss><channel><item><title>Other S01E01</title><link>https://example.com/1</link></item><item><title>Fixture S01E02 2160p</title><link>https://example.com/2</link></item></channel></rss>'
    monkeypatch.setattr(feeds,'fetch_rss',lambda u:raw)
    feeds.scan({'id':fid,'kind':'rss','secret':seal({'url':'https://example.com/rss'}),'config':cfg})
    with db.tx() as c:
        entries=c.execute('SELECT title FROM feed_entries').fetchall()
        assert len(entries)==1 and entries[0]['title']=='Fixture S01E02 2160p'
        assert c.execute('SELECT config FROM feeds').fetchone()['config']['last_filtered']==1

def test_disk_admission_counts_double_staging_and_concurrent_reservations(monkeypatch):
    a=workflow.create_job('a',{'source':'tmdb','media_id':1,'media_type':'movie'},{'mode':'upload_then_delete'})
    b=workflow.create_job('b',{'source':'tmdb','media_id':2,'media_type':'movie'},{'mode':'upload_then_delete'})
    monkeypatch.setattr(capacity,'status',lambda:{'usable':100})
    with db.tx() as c:c.execute("UPDATE jobs SET state='downloading'")
    capacity.admit(a,30)
    from orchestrator.adapters import Deferred
    with pytest.raises(Deferred):capacity.admit(b,30)
    with db.tx() as c:c.execute("UPDATE jobs SET state='completed' WHERE id=%s",(a['id'],))
    capacity.admit(b,30)

def test_duplicate_cloud_basenames_keep_separate_strm_and_manifest(tmp_path):
    cid=account();ident={'source':'tmdb','media_id':1,'media_type':'tv','season':1,'episode':2}
    db.save_setting('gateway_secret',seal({'token':'x'*40}))
    meta={'_title':'Fixture','origin_country':['CN']};files=[]
    for i in range(2):
        rid=uuid.uuid4()
        with db.tx() as c:c.execute("INSERT INTO resources(id,asset_key,connector_id,path,size,identity) VALUES(%s,%s,%s,%s,10,%s)",(rid,media.asset_key(ident),cid,'/drive/'+str(i)+'/S01E02.mkv',Jsonb(ident)))
        entry={'id':str(rid),'connector_id':str(cid),'path':'/drive/'+str(i)+'/S01E02.mkv','name':'S01E02.mkv','size':10}
        files+=media.organize({'id':uuid.uuid4(),'title':'Fixture','identity':ident},[entry],meta)
    assert len(set(files))==2 and all(Path(p).exists() for p in files)
    manifest=next((config.ROOT/'library').rglob('resource-manifest.json'))
    assert len(json.loads(manifest.read_text())['files'])==2

def test_resource_delete_removes_only_selected_file_and_exclusive_metadata(monkeypatch):
    from orchestrator.api import app
    cid=account();rid=uuid.uuid4();ident={'source':'tmdb','media_id':1,'media_type':'movie'}
    with db.tx() as c:c.execute("INSERT INTO resources(id,asset_key,connector_id,path,size,identity) VALUES(%s,%s,%s,'/drive/test.mp4',10,%s)",(rid,media.asset_key(ident),cid,Jsonb(ident)))
    directory=config.ROOT/'metadata'/digest(media.asset_key(ident));directory.mkdir(parents=True);(directory/'poster.jpg').write_bytes(b'x')
    removed=[]
    class Cloud:
        def __init__(self,row):pass
        def stat(self,path):
            if removed:
                from orchestrator.adapters import UpstreamError
                raise UpstreamError('missing',404)
            return {'size':10}
        def call(self,op,body):removed.append((op,body))
    monkeypatch.setattr(resource_delete,'OpenList',Cloud)
    with TestClient(app) as client:
        headers={'X-JW-Intent':'admin'};client.post('/api/login',headers=headers,json={'username':'admin','password':(config.ROOT/'initial-admin.txt').read_text().strip()})
        assert client.post('/api/resources/'+str(rid)+'/delete',headers=headers,json={'confirm_name':'wrong'}).status_code==400
        assert client.post('/api/resources/'+str(rid)+'/delete',headers=headers,json={'confirm_name':'test.mp4'}).status_code==200
    assert resource_delete.one()
    assert removed==[('remove',{'dir':'/drive','names':['test.mp4']})] and not directory.exists()
    with db.tx() as c:
        assert not c.execute('SELECT 1 FROM resources').fetchone()
        assert c.execute('SELECT state,secret FROM resource_deletions').fetchone()=={'state':'completed','secret':''}

def test_search_and_pagination_counts_match_filter():
    from orchestrator.api import app
    with db.tx() as c:
        for i in range(35):c.execute('INSERT INTO subscriptions(id,title,identity,policy,enabled) VALUES(%s,%s,%s,%s,true)',(uuid.uuid4(),'Fixture '+str(i),Jsonb({'source':'tmdb','media_id':i+1,'media_type':'tv','season':1}),Jsonb({})))
    with TestClient(app) as client:
        headers={'X-JW-Intent':'admin'};client.post('/api/login',headers=headers,json={'username':'admin','password':(config.ROOT/'initial-admin.txt').read_text().strip()})
        result=client.get('/api/subscriptions?q=Fixture&page=2&state=enabled').json()
        assert result['total']==35 and len(result['items'])==5
        assert client.get('/api/subscriptions?q=missing').json()['total']==0


def test_delete_one_replica_keeps_primary_mapping_and_shared_art(monkeypatch):
    from orchestrator.api import app
    cid=account();a,b=uuid.uuid4(),uuid.uuid4();ident={'source':'tmdb','media_id':1,'media_type':'movie'}
    mapping=config.ROOT/'library'/'movie'/'movie.strm';mapping.parent.mkdir(parents=True);mapping.write_text('shared')
    directory=config.ROOT/'metadata'/digest(media.asset_key(ident));directory.mkdir(parents=True);(directory/'poster.jpg').write_bytes(b'x')
    with db.tx() as c:
        for rid,name in [(a,'primary'),(b,'secondary')]:c.execute("INSERT INTO resources(id,asset_key,connector_id,path,size,identity,labels,emby_item_id,emby_source_id) VALUES(%s,%s,%s,%s,10,%s,%s,'native','version')",(rid,media.asset_key(ident),cid,'/drive/'+name+'.mp4',Jsonb(ident),Jsonb({'library_path':str(mapping)})))
    class Cloud:
        def __init__(self,row):self.deleted=False
        def stat(self,path):
            if self.deleted:
                from orchestrator.adapters import UpstreamError
                raise UpstreamError('missing',404)
            return {'size':10}
        def call(self,op,body):self.deleted=True
    monkeypatch.setattr(resource_delete,'OpenList',Cloud)
    with TestClient(app) as client:
        headers={'X-JW-Intent':'admin'};client.post('/api/login',headers=headers,json={'username':'admin','password':(config.ROOT/'initial-admin.txt').read_text().strip()})
        assert client.post('/api/resources/'+str(b)+'/delete',headers=headers,json={'confirm_name':'secondary.mp4','all_copies':False}).status_code==200
    assert resource_delete.one()
    with db.tx() as c:assert c.execute('SELECT id FROM resources').fetchone()['id']==a
    assert mapping.is_file() and directory.is_dir()


def test_native_mapping_repair_updates_equivalent_copies_without_identity_drift():
    from orchestrator import mappings
    cid=account();rid=uuid.uuid4();ident={'source':'tmdb','media_id':1,'media_type':'tv','season':1,'episode':2}
    with db.tx() as c:
        c.execute("INSERT INTO resources(id,asset_key,connector_id,path,size,identity,labels,emby_item_id,emby_source_id) VALUES(%s,'one',%s,'/drive/S01E02.mkv',10,%s,%s,'old','version-old')",(rid,cid,Jsonb(ident),Jsonb({'library_path':'/data/library/show/Season 01/S01E02.strm'})))
        row=c.execute('SELECT * FROM resources WHERE id=%s',(rid,)).fetchone()
    class Emby:
        def api(self,*a,**kw):
            class Response:
                def json(self):return {'Items':[]}
            return Response()
        def find(self,identity):
            assert identity==ident
            return [{'Id':'new','Path':'/media/jianwei/show/Season 01/S01E02.strm','MediaSources':[{'Id':'version-new','Path':'http://local/'+str(rid)}]}]
    assert mappings.repair(row,Emby())
    with db.tx() as c:
        result=c.execute('SELECT * FROM resources WHERE id=%s',(rid,)).fetchone()
        assert result['emby_item_id']=='new' and result['emby_source_id']=='version-new' and result['identity']==ident


def test_strm_probe_requires_real_streams_and_never_reports_watch_events():
    from orchestrator.adapters import Emby,Deferred
    emby=object.__new__(Emby);calls=[];streams=[]
    class Response:
        def __init__(self,data):self.data=data
        def json(self):return self.data
    def api(method,path,**kwargs):
        calls.append((method,path,kwargs))
        if path=='/Users':return Response([{'Id':'admin','Policy':{'IsAdministrator':True}}])
        assert method=='POST' and path=='/Items/65/PlaybackInfo'
        body=kwargs['json'];assert body['IsPlayback'] and not body['EnableTranscoding'] and not body['EnableDirectStream']
        return Response({'MediaSources':[{'Id':'mediasource_65','MediaStreams':streams}]})
    emby.api=api
    with pytest.raises(Deferred):emby.probe('65')
    streams.append({'Type':'Video','Codec':'hevc','Width':3840,'Height':1600})
    result=emby.probe('65');assert result['MediaSources'][0]['MediaStreams']==streams
    assert all('/Sessions' not in path for _,path,_ in calls)


def test_cropped_scope_video_preserves_resolution_tier_from_actual_width():
    result=media.native_labels({'resolution':'unknown'},{'MediaSources':[{'Bitrate':8000000,'RunTimeTicks':15000000000,'MediaStreams':[{'Type':'Video','Width':3840,'Height':1600,'Codec':'hevc'}]}]})
    assert result['resolution']=='2160p' and result['height']==1600 and result['runtime_ticks']==15000000000


def test_overview_uses_real_imported_episode_not_scan_count():
    from orchestrator.api import overview
    cid=account();identity={'source':'tmdb','media_id':223911,'media_type':'tv','season':1}
    with db.tx() as c:
        c.execute("INSERT INTO subscriptions(id,title,identity,policy,last_count) VALUES(%s,'fixture',%s,'{}',1)",(uuid.uuid4(),Jsonb(identity)))
        for episode in (166,169):c.execute("INSERT INTO resources(id,asset_key,connector_id,path,size,identity,emby_item_id) VALUES(%s,'fixture',%s,%s,10,%s,'native')",(uuid.uuid4(),cid,'/drive/'+str(episode)+'.mkv',Jsonb(identity|{'episode':episode})))
    sub=overview()['subscriptions'][0]
    assert sub['last_count']==1 and sub['latest_episode']==169 and sub['latest_season']==1
