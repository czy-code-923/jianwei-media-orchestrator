import io,time,uuid,json,hashlib,hmac
from pathlib import Path
import pytest
from PIL import Image
from psycopg.types.json import Jsonb
from fastapi.testclient import TestClient
from orchestrator import db,media,workflow,naming,recognition,indexer,artwork,catalog,feeds,gateway
from orchestrator.security import seal
from test_workflow import isolated,IDENT
from test_sources_and_retention import source,candidate

TV={'source':'tmdb','media_id':223911,'media_type':'tv','season':1}
META={'id':223911,'_title':'仙逆','_aliases':['Renegade Immortal'],'_season':{'season_number':1,'episodes':[{'id':i,'episode_number':i,'air_date':'2020-01-01'} for i in range(1,201)]}}

def resource(path,identity=None,account=None,sha='',size=100,mapped=False,labels=None):
    rid=uuid.uuid4();ident=identity or {}
    with db.tx() as c:c.execute('INSERT INTO resources(id,path,size,identity,asset_key,connector_id,provider_hash,emby_item_id,emby_source_id,verified_at,labels) VALUES(%s,%s,%s,%s,%s,%s,%s,%s,%s,CASE WHEN %s THEN now() ELSE NULL END,%s)',(rid,path,size,Jsonb(ident),media.asset_key(ident),account,sha,'native' if mapped else '', 'version' if mapped else '',mapped,Jsonb(labels or {})))
    return rid

def row(rid):
    with db.tx() as c:return c.execute('SELECT * FROM resources WHERE id=%s',(rid,)).fetchone()

@pytest.mark.parametrize('path,season,episode',[
 ('/cloud/仙逆/Season 01/166 4K.mkv',1,166),
 ('/cloud/仙逆/第一季/第169集.mkv',1,169),
 ('/cloud/仙逆/Renegade.Immortal.S01E169.1080p.mkv',1,169)])
def test_conservative_season_episode_parsing(path,season,episode):
    value=naming.parse(path);assert value['season']==season and value['episode']==episode
    assert value['title']=='仙逆'

def test_conflicts_and_random_names_are_manual():
    assert naming.parse('/cloud/仙逆/Season 02/Show.S01E01.mkv')['manual_reason']
    assert naming.parse('/115-main/国产电影/测试/miomizuki0_2026-09-12-00-19-45_1789143585051.mp4')['manual_reason']
    assert naming.parse('/cloud/Film/Film.1920x1080.H264.mkv')['year'] is None

def test_pack_matching_and_explicit_boundaries():
    pack={'title':'仙逆.S01E001-E020.2160p.WEB-DL'}
    assert media.release_scope(pack['title'])=={'season':1,'start':1,'end':20,'pack':True}
    assert media.matches(pack,TV|{'episode':12},['仙逆'])
    assert not media.matches(pack,TV|{'episode':21},['仙逆'])
    assert media.matches(pack,TV|{'episode_start':5,'episode_end':10},['仙逆'])
    assert not media.matches(pack,TV|{'season':2,'episode_start':1,'episode_end':20},['仙逆'])
    assert media.expected_episodes({},TV|{'episode_start':1,'episode_end':20})==set(range(1,21))

def test_collection_search_creates_one_parent_and_per_episode_resource_keys(monkeypatch):
    from orchestrator import sources
    source('emby');sid=source();job=workflow.create_job('仙逆',TV|{'episode_start':1,'episode_end':20},{'collection_only':True})
    class Emby:
        def find(self,*a):return []
    monkeypatch.setattr(workflow,'adapter',lambda *a:Emby())
    monkeypatch.setattr(media,'metadata',lambda *a,**k:META)
    monkeypatch.setattr(sources,'collect',lambda *a,**k:[candidate(sid,'仙逆.S01E001-E020.2160p')])
    workflow.step(workflow.claim('fixture'))
    with db.tx() as c:
        assert c.execute('SELECT count(*) AS n FROM jobs').fetchone()['n']==1
        assert c.execute('SELECT state FROM jobs').fetchone()['state']=='downloading'
    a=workflow.save_resource(job,None,'/data/downloads/仙逆.S01E01.mkv',100)
    b=workflow.save_resource(job,None,'/data/downloads/仙逆.S01E02.mkv',100)
    assert row(a)['identity']['episode']==1 and row(b)['identity']['episode']==2
    assert row(a)['asset_key']!=row(b)['asset_key']

def test_identify_exact_unique_title_and_reject_ambiguity(monkeypatch):
    source('tmdb')
    rid=resource('/cloud/仙逆/Season 01/166 4K.mkv')
    monkeypatch.setattr(catalog,'search',lambda *a,**k:{'items':[{'id':223911,'name':'仙逆'}]})
    monkeypatch.setattr(media,'metadata',lambda *a,**k:META)
    result=recognition.identify(row(rid));assert result['state']=='matched'
    assert row(rid)['identity']['episode']==166 and row(rid)['identity']['season']==1
    assert 'S01E166' in result['proposed_name']
    original=resource('/cloud/同名片/同名片.mp4')
    monkeypatch.setattr(catalog,'search',lambda *a,**k:{'items':[{'id':1,'title':'同名片'},{'id':2,'title':'同名片'}]})
    assert recognition.identify(row(original))['state']=='manual' and not row(original)['identity']

def test_late_copy_reuses_mapping_without_extra_job_or_strm(monkeypatch):
    a=source('openlist');b=source('openlist');sha='a'*40
    primary=resource('/main/Film.mp4',IDENT,a,sha,mapped=True,labels={'library_path':'/data/library/Film.strm'})
    secondary=resource('/second/Film.mp4',IDENT,b,sha)
    class Cloud:
        def __init__(self,*a):pass
        def stat(self,*a):return {'size':100,'hash_info':{'sha1':sha}}
    monkeypatch.setattr(recognition,'OpenList',Cloud)
    result=recognition.queue_resource(secondary)
    assert result['merged'] and row(secondary)['emby_item_id']=='native'
    assert row(secondary)['labels']['strm_anchor']==str(primary)
    with db.tx() as c:assert c.execute('SELECT count(*) AS n FROM jobs').fetchone()['n']==0
    assert recognition.queue_resource(secondary)['skipped']

def test_shared_strm_survives_replica_rescrape_and_removed_primary_anchor(monkeypatch,tmp_path):
    a=source('openlist');b=source('openlist');db.save_setting('gateway_secret',seal({'token':'x'*40}))
    primary=resource('/main/Film.mp4',IDENT,a,'a'*40,mapped=True)
    folder=tmp_path/'library/movies'/'Film [tmdbid=123]';folder.mkdir(parents=True)
    stream=folder/'Film.strm';stream.write_text('http://jianwei-scheduler/internal/source/'+str(primary))
    copy=resource('/second/Film.mp4',IDENT,b,'a'*40,mapped=True,labels={'library_path':str(stream),'replica_of':str(primary),'strm_anchor':str(primary)})
    image=tmp_path/'metadata'/'fixture';image.mkdir(parents=True)
    monkeypatch.setattr(artwork,'prepare',lambda *a,**k:image)
    original=stream.read_bytes();paths=media.organize({'id':uuid.uuid4(),'identity':IDENT,'title':'Film'},[workflow.resource_entry(row(copy))],{'_title':'Film','id':123})
    assert paths==[str(stream)] and stream.read_bytes()==original
    assert len(list((tmp_path/'library').rglob('*.strm')))==1
    with db.tx() as c:c.execute('DELETE FROM resources WHERE id=%s',(primary,))
    monkeypatch.setattr(gateway,'choose',lambda *a,**k:{'mode':'redirect','url':'https://cdn.example/video.mp4'})
    sig=hmac.new(b'x'*40,str(primary).encode(),hashlib.sha256).hexdigest()
    with TestClient(gateway.app) as client:
        from orchestrator.probe_guard import permission
        with permission('native'):
            response=client.get('/internal/source/'+str(primary)+'?sig='+sig,follow_redirects=False)
        assert response.status_code==302 and response.headers['location']=='https://cdn.example/video.mp4'
        with db.tx() as c:c.execute("UPDATE resources SET expires_at=now()-interval '1 minute' WHERE id=%s",(copy,))
        assert client.get('/internal/source/'+str(primary)+'?sig='+sig,follow_redirects=False).status_code==503

def test_automation_reclaims_lease_and_leaves_unknown_file_manual():
    rid=resource('/cloud/123456789012345678.mp4')
    batch=recognition.submit(recognition.AutoOrganize(ids=[rid]))
    assert recognition.submit(recognition.AutoOrganize(ids=[rid]))['id']==batch['id']
    with db.tx() as c:c.execute("UPDATE resource_automation SET state='running',lease_until=now()-interval '1 minute'")
    assert recognition.one()
    with db.tx() as c:
        result=c.execute('SELECT * FROM resource_automation').fetchone()
        assert result['state']=='completed' and result['cursor']==1 and result['results'][0]['state']=='manual'
        assert c.execute('SELECT count(*) AS n FROM jobs').fetchone()['n']==0

def test_automation_results_are_bounded_and_searchable():
    from orchestrator.api import app,admin
    app.dependency_overrides[admin]=lambda:None
    try:
        with TestClient(app) as client:
            bid=uuid.uuid4();items=[{'id':str(uuid.uuid4()),'path':'/test/file%03d.mp4'%i,'state':'manual','reason':'无法唯一识别'} for i in range(105)]
            with db.tx() as c:c.execute("INSERT INTO resource_automation(id,fingerprint,ids,state,results) VALUES(%s,'fixture','[]','completed',%s)",(bid,Jsonb(items)))
            listed=client.get('/api/resources/automation').json()['items'][0]
            assert len(listed['results'])==50 and listed['result_total']==105
            paged=client.get('/api/resources/automation/'+str(bid)+'?page=2').json()
            assert paged['result_total']==105 and len(paged['items'])==30 and paged['items'][0]['path'].endswith('file030.mp4')
            filtered=client.get('/api/resources/automation/'+str(bid)+'?q=file104&state=manual').json()
            assert filtered['result_total']==1 and len(filtered['items'])==1
    finally:app.dependency_overrides.clear()

def test_default_episode_follow_does_not_download_whole_pack_repeatedly(monkeypatch):
    from orchestrator import sources,rss_rules
    sid=source();pack=candidate(sid,'仙逆.S01E001-E020.2160p');single=candidate(sid,'仙逆.S01E012.1080p')
    monkeypatch.setattr(rss_rules,'candidates',lambda *a:[])
    class Provider:
        def search(self,*a):return [pack,single]
    monkeypatch.setattr(sources,'adapter',lambda *a:Provider())
    ident=TV|{'episode':12}
    assert sources.collect(ident,'仙逆',['仙逆'],{})==[single]
    assert sources.collect(ident,'仙逆',['仙逆'],{},force_api=True)[0]==pack

def test_subscription_collection_queues_one_range_and_cancelled_episodes_stay_cancelled(monkeypatch):
    sid=uuid.uuid4();identity=TV|{'episode_start':1,'episode_end':20}
    with db.tx() as c:c.execute('INSERT INTO subscriptions(id,title,identity,policy,enabled) VALUES(%s,%s,%s,%s,true)',(sid,'仙逆',Jsonb(identity),Jsonb({'subscription_mode':'collection','collection_only':True})))
    monkeypatch.setattr(media,'metadata',lambda *a,**k:META)
    assert indexer.subscriptions()
    with db.tx() as c:
        jobs=c.execute('SELECT * FROM jobs').fetchall();assert len(jobs)==1 and jobs[0]['identity']['episode_end']==20
        c.execute("UPDATE jobs SET state='cancelled'");c.execute('UPDATE subscriptions SET next_run=now()')
    assert indexer.subscriptions()
    with db.tx() as c:assert c.execute('SELECT count(*) AS n FROM jobs').fetchone()['n']==1

def test_batch_partial_results_and_subscription_pause_during_metadata(monkeypatch):
    from orchestrator.api import app,admin
    app.dependency_overrides[admin]=lambda:None
    try:
        with TestClient(app) as client:
            done=workflow.create_job('done',IDENT);active=workflow.create_job('active',IDENT|{'media_id':124})
            with db.tx() as c:c.execute("UPDATE jobs SET state='completed' WHERE id=%s",(done['id'],))
            headers={'X-JW-Intent':'admin'}
            result=client.post('/api/batch/jobs',json={'ids':[str(done['id']),str(active['id'])],'action':'archive'},headers=headers)
            assert result.status_code==200 and result.json()['submitted']==1 and result.json()['skipped']==1
            sid=uuid.uuid4()
            assert client.put('/api/subscriptions/'+str(sid),json={'title':'仙逆','identity':TV,'enabled':True},headers=headers).status_code==200
            def metadata(*a,**k):
                assert client.post('/api/batch/subscriptions',json={'ids':[str(sid)],'action':'pause'},headers=headers).status_code==200
                return META
            monkeypatch.setattr(media,'metadata',metadata)
            assert indexer.subscriptions()
            with db.tx() as c:
                assert not c.execute('SELECT enabled FROM subscriptions').fetchone()['enabled']
                assert c.execute('SELECT count(*) AS n FROM jobs').fetchone()['n']==2
    finally:app.dependency_overrides.clear()

def test_share_collection_only_allows_bound_season_range():
    feed={'kind':'share','name':'仙逆合集','config':{'collection_only':True,'identity':TV|{'episode_start':1,'episode_end':20}}}
    assert feeds.entry_identity(feed,'仙逆.S01E12.mkv')['episode']==12
    assert feeds.entry_identity(feed,'12 4K.mkv')['episode']==12
    assert not feeds.entry_identity(feed,'仙逆.S01E21.mkv')
    assert not feeds.entry_identity(feed,'Season 02/12.mkv')
    assert not feeds.entry_identity(feed,'未标季集的文件.mkv')

def test_atomic_metadata_write_keeps_mtime_and_image_url_cache(monkeypatch,tmp_path):
    path=tmp_path/'same.nfo';media.atomic_write(path,b'same');old=path.stat().st_mtime_ns
    media.atomic_write(path,b'same');assert path.stat().st_mtime_ns==old
    (tmp_path/'metadata').mkdir();raw=io.BytesIO();Image.new('RGB',(240,360),'blue').save(raw,'PNG');calls=[]
    class Response:
        status_code=200
        def __enter__(self):return self
        def __exit__(self,*a):pass
        def raise_for_status(self):pass
        def iter_bytes(self):yield raw.getvalue()
    class Client:
        def __init__(self,*a,**k):pass
        def __enter__(self):return self
        def __exit__(self,*a):pass
        def stream(self,*a,**k):calls.append(1);return Response()
    monkeypatch.setattr(artwork,'endpoint',lambda *a,**k:None);monkeypatch.setattr(artwork.httpx,'Client',Client)
    url='https://image.tmdb.org/t/p/w780/fixture.jpg'
    assert artwork.fetch(url,tmp_path/'one.jpg') and artwork.fetch(url,tmp_path/'two.jpg')
    (tmp_path/'two.jpg').write_bytes(b'broken')
    assert artwork.fetch(url,tmp_path/'two.jpg') and len(calls)==1
    with Image.open(tmp_path/'two.jpg') as image:assert image.format=='JPEG' and image.mode=='RGB'

def test_tvdb_default_order_normalizes_chinese_season_episode_and_images():
    from orchestrator.tvdb import TVDB
    provider=object.__new__(TVDB)
    def get(path,**kw):
        if path.endswith('/extended'):return {'data':{'id':1,'name':'Series','image':'https://artworks.thetvdb.com/poster.jpg','country':'chn','genres':[{'name':'Animation'}],'seasons':[{'number':1,'image':'https://artworks.thetvdb.com/season.jpg'}]}}
        if path.endswith('/translations/zho'):return {'data':{'name':'剧名','overview':'中文简介'}}
        return {'data':{'episodes':[{'id':123,'seasonNumber':1,'number':1,'aired':'2020-01-01','name':'第一集','image':'https://artworks.thetvdb.com/episode.jpg'}]},'links':{'next':None}}
    provider.get=get
    data=provider.metadata({'media_id':1,'media_type':'tv','season':1})
    assert data['title']=='剧名' and data['origin_country']==['CN'] and data['genres'][0]['id']==16
    assert data['_season']['episodes'][0]['episode_number']==1 and data['_season']['_poster_url']

def test_season_overview_fill_preserves_metadata_and_respects_existing_or_locked_text():
    original={'Id':'64','Name':'第1季','Type':'Season','Overview':'','ProviderIds':{'Tmdb':'1'},'IndexNumber':1,'Genres':['动画'],'LockedFields':[]}
    calls=[]
    class Emby:
        def api(self,method,path,**kwargs):
            if method=='GET':return type('Response',(),{'json':lambda s:{'Items':[dict(original)]}})()
            calls.append(kwargs['json'])
    assert artwork.sync_missing_overview(Emby(),'64','剧集简介兜底')
    assert calls[0]['Name']==original['Name'] and calls[0]['ProviderIds']==original['ProviderIds'] and calls[0]['Genres']==['动画']
    original['Overview']='手工简介';assert not artwork.sync_missing_overview(Emby(),'64','替代文字')
    original['Overview']='';original['LockedFields']=['Overview'];assert not artwork.sync_missing_overview(Emby(),'64','替代文字')
    assert len(calls)==1

def test_scanner_infers_folder_season_for_tagged_bare_episode():
    assert indexer.infer_identity('/cloud/国漫/仙逆 [tmdbid=223911]/Season 01/166 4K.mkv')==TV|{'episode':166}
    assert indexer.infer_identity('/cloud/国漫/仙逆 [tmdbid=223911]/Season 01/杂乱文件.mkv') is None

def test_later_copy_automatically_inherits_only_unambiguous_content_identity(monkeypatch):
    from orchestrator import recognition
    primary=uuid.uuid4();later=uuid.uuid4();account=uuid.uuid4();sha='a'*40
    with db.tx() as c:
        c.execute("INSERT INTO connectors(id,name,kind,config,secret) VALUES(%s,'drive','openlist','{}','')",(account,))
        for rid,ident,item in [(primary,IDENT,'13'),(later,{},'')]:
            c.execute("INSERT INTO resources(id,asset_key,connector_id,path,size,identity,labels,provider_hash,emby_item_id,emby_source_id,verified_at) VALUES(%s,%s,%s,%s,10,%s,'{}',%s,%s,'source',CASE WHEN %s<>'' THEN now() ELSE NULL END)",(rid,media.asset_key(ident) if ident else 'unknown',account,'/'+str(rid),Jsonb(ident),sha,item,item))
    calls=[];monkeypatch.setattr(recognition,'queue_resource',lambda rid,**kw:calls.append(rid))
    assert recognition.alias_one() and calls==[later]
    with db.tx() as c:
        row=c.execute('SELECT identity FROM resources WHERE id=%s',(later,)).fetchone();assert row['identity']==IDENT
        c.execute("UPDATE resources SET labels='{}',identity=%s WHERE id=%s",(Jsonb(IDENT|{'media_id':999}),later))
    calls.clear();assert recognition.alias_one() and not calls
