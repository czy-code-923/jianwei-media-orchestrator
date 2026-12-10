import uuid
import pytest
from fastapi.testclient import TestClient
from orchestrator import db,api,automation,naming,media,indexer,recognition,catalog,scan_schedule
from test_workflow import isolated
from test_automation import resource,row,TV,META
from test_sources_and_retention import source

@pytest.mark.parametrize('name,title,ep',[
 ('仙逆 167集.mp4','仙逆',167),('仙逆167集.mp4','仙逆',167),
 ('仙逆 第167集 2160p WEB-DL.mkv','仙逆',167),
 ('Renegade.Immortal.S01E167.2160p.WEB-DL.H265.AAC-MTeam.mkv','Renegade Immortal',167),
 ('[MTeam][仙逆][2023][S01E167][4K][WEB-DL][国语中字].mkv','仙逆',167),
 ('[PTerWEB][Renegade Immortal][S01E167][2160p].mkv','Renegade Immortal',167),
 ('[国英双语][仙逆][S01E167][2160p].mkv','仙逆',167),
 ('[Lilith-Raws] 作品 - 12 [Baha][WEB-DL][1080p][AVC AAC].mkv','作品',12),
 ('[字幕组][作品][012][1080P][CHS].mp4','作品',12),
 ('Show.Name.2x03.1080p.WEB-DL.mkv','Show Name',3),
 ('작품 시즌 2 제12화.mkv','작품',12),('作品 第二期 第十二話.mkv','作品',12),
 ('仙逆.EP167.2023.1080p.mkv','仙逆',167)])
def test_tracker_and_loose_names(name,title,ep):
    parsed=naming.parse('/cloud/'+name)
    assert parsed.get('title')==title and parsed.get('episode')==ep,parsed

@pytest.mark.parametrize('folder',['Inbox','inbox','INBOX','Incoming','待整理','待入库'])
def test_intake_folder_does_not_override_real_filename_title(folder):
    value=naming.parse('/115-main/'+folder+'/完美世界.2021.S01E064.mp4')
    assert (value['title'],value['file_title'],value['year'],value['season'],value['episode'])==('完美世界','完美世界',2021,1,64)
    nested=naming.parse('/115-main/'+folder+'/黑镜/Season 01/Black.Mirror.2011.S01E03.mkv')
    assert nested['title']=='黑镜' and nested['file_title']=='Black Mirror'

@pytest.mark.parametrize('title,expected',[
 ('Alien.1979.1080p.BluRay','Alien'),('The.Last.of.Us.S01E02.2160p.WEB-DL','The Last of Us'),
 ('仙逆.S01E167.2160p','仙逆'),('[仙逆][第167集][4K]','仙逆')])
def test_keyword_boundaries_accept(title,expected):
    assert media.matches({'title':title},{'media_type':'movie'},[expected])

@pytest.mark.parametrize('title,expected',[
 ('Aliens.1986.1080p.BluRay','Alien'),('仙逆传.S01E167','仙逆'),
 ('FakeShow.S01E01','Show'),('2001.A.Space.Odyssey.1968.2160p','200')])
def test_keyword_boundaries_reject(title,expected):
    assert not media.matches({'title':title},{'media_type':'movie'},[expected])
    assert not media.matches({'title':'Blackbird.2020.1080p'},{'media_type':'movie'},['Black Bird'])

@pytest.mark.parametrize('filename,title',[
 ('1917.2019.2160p.BluRay.mkv','1917'),('2001.A.Space.Odyssey.1968.1080p.mkv','2001 A Space Odyssey'),
 ('Blade.Runner.2049.2017.2160p.mkv','Blade Runner 2049'),('The.Last.of.Us.S01E02.1080p.mkv','The Last of Us')])
def test_numeric_title_keywords_are_preserved(filename,title):
    assert naming.clean_title(filename)==title

@pytest.mark.parametrize('title,start,end',[
 ('仙逆.S01E001-E020.2160p',1,20),('仙逆 第1季 1-20集 4K',1,20),
 ('仙逆 S01 EP01-EP20 1080p',1,20),('仙逆 S01 全20集',1,20)])
def test_pt_collection_scope(title,start,end):
    value=media.release_scope(title)
    assert value['season']==1 and value['start']==start and value['end']==end and value['pack']
    assert media.matches({'title':title},TV|{'episode':12},['仙逆'])
    assert not media.matches({'title':title},TV|{'episode':21},['仙逆'])
    assert naming.parse('/cloud/'+title+'.mkv').get('manual_reason')

def test_exact_reported_filename_identifies_single_season(monkeypatch):
    source('tmdb')
    rid=resource('/115-main/国产电影/测试/仙逆 167集.mp4')
    monkeypatch.setattr(catalog,'search',lambda *a,**k:{'items':[{'id':223911,'name':'仙逆'}]})
    monkeypatch.setattr(media,'metadata',lambda *a,**k:META|{'_seasons':[META['_season']]})
    result=recognition.identify(row(rid))
    assert result['state']=='matched' and result['identity']['season']==1 and result['identity']['episode']==167
    assert 'category' not in result['identity'] and result['proposed_name']=='仙逆 - S01E167.mp4'

def test_unspecified_season_stays_manual_with_multiple_seasons(monkeypatch):
    source('tmdb')
    rid=resource('/cloud/仙逆 167集.mp4')
    monkeypatch.setattr(catalog,'search',lambda *a,**k:{'items':[{'id':223911,'name':'仙逆'}]})
    monkeypatch.setattr(media,'metadata',lambda *a,**k:META|{'_seasons':[{'season_number':1},{'season_number':2}]})
    assert recognition.identify(row(rid))['state']=='manual' and not row(rid)['identity']

def test_real_mteam_release_aliases_and_numeric_quality(monkeypatch):
    source('tmdb')
    rid=resource('/cloud/Renegade.Immortal.S01E169.1080p.TX.WEB-DL.AAC2.0.H.264-MWeb.mkv')
    monkeypatch.setattr(catalog,'search',lambda *a,**k:{'items':[{'id':223911,'name':'仙逆'}]})
    monkeypatch.setattr(media,'metadata',lambda *a,**k:META|{'_aliases':['Renegade Immortal']})
    assert recognition.identify(row(rid))['state']=='matched'
    pt={'title':'Renegade Immortal S01E169 1080p TX WEB-DL AAC2.0 H.264-MWeb','alt_title':'仙逆 年番3 | 2026 | 第1季第169集'}
    assert media.matches(pt,TV|{'episode':169},['仙逆'])
    assert not media.matches(pt,TV|{'episode':168},['仙逆'])
    assert media.quality('Movie.720.2020.WEB-DL')['resolution']=='unknown'
    assert media.quality('Movie.2020.8K.WEB-DL')['resolution']=='4320p'
    assert media.quality('Movie_1080P_WEB-DL')['resolution']=='1080p'
    assert not media.matches({'title':'Other.Show.S01E01','alt_title':'其他剧 | 主演: Alien'}, {'media_type':'movie'},['Alien'])

def test_persistent_scan_spacing_budget_and_next_hour(monkeypatch):
    cid=source('openlist');db.save_setting('automation',{'scan_pages_per_hour':1,'scan_spacing_seconds':30})
    first=scan_schedule.claim();assert first and str(first[0]['id'])==cid
    with db.tx() as c:c.execute('UPDATE index_cursors SET next_run=now()-interval \'1 second\'')
    assert scan_schedule.claim() is None
    with db.tx() as c:c.execute("UPDATE index_cursors SET lease_until=now()-interval '1 second'")
    gates=db.setting('scan_account_budget');gates[str(cid)]['window']-=3601;gates[str(cid)]['next']=0;db.save_setting('scan_account_budget',gates)
    assert scan_schedule.claim()

def test_scanner_does_not_starve_other_accounts_or_retry_failure_immediately(monkeypatch):
    source('openlist');source('openlist');calls=[]
    class Cloud:
        def __init__(self,r):self.row=r
        def list(self,*a):calls.append(self.row['id']);raise RuntimeError('unavailable')
    monkeypatch.setattr(indexer,'OpenList',Cloud)
    assert indexer.one() and indexer.one() and len(set(calls))==2
    assert not indexer.one()

def test_disabled_scan_and_limits():
    source('openlist');db.save_setting('automation',{'scan_enabled':False})
    assert not indexer.one()
    api.app.dependency_overrides[api.admin]=lambda:None
    try:
        with TestClient(api.app) as client:
            assert client.put('/api/automation',json={'scan_spacing_seconds':1},headers={'X-JW-Intent':'admin'}).status_code==422
            assert client.put('/api/automation',json={'scan_pages_per_hour':121},headers={'X-JW-Intent':'admin'}).status_code==422
    finally:api.app.dependency_overrides.clear()

def test_processing_batch_protects_running_and_requires_archival():
    ids=[uuid.uuid4() for _ in range(3)]
    with db.tx() as c:
        for ident,state in zip(ids,['completed','running','failed']):c.execute("INSERT INTO media_operations(id,kind,title,state) VALUES(%s,'scrape','fixture',%s)",(ident,state))
    api.app.dependency_overrides[api.admin]=lambda:None
    try:
        with TestClient(api.app) as client:
            h={'X-JW-Intent':'admin'};body={'ids':list(map(str,ids)),'action':'archive'}
            r=client.post('/api/batch/operations',json=body,headers=h).json();assert r['submitted']==2 and r['skipped']==1
            assert client.post('/api/batch/operations',json=body|{'action':'purge'},headers=h).status_code==400
            r=client.post('/api/batch/operations',json=body|{'action':'purge','confirm':'清理记录'},headers=h).json();assert r['submitted']==2 and r['skipped']==1
            with db.tx() as c:assert c.execute('SELECT state FROM media_operations').fetchone()['state']=='running'
    finally:api.app.dependency_overrides.clear()
