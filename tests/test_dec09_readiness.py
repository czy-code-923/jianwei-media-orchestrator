import importlib.util,json,time,uuid
from pathlib import Path
import pytest
from orchestrator import db,naming,metadata_policy,mirror_runtime,link_flight,adapters,feeds
from orchestrator.security import digest,seal
from test_workflow import isolated
from test_dec07_features import account

def recovery():
    spec=importlib.util.spec_from_file_location('recovery_test',Path(__file__).parents[1]/'scripts/lease_recovery.py')
    module=importlib.util.module_from_spec(spec);spec.loader.exec_module(module);return module

def test_host_recovery_proves_dead_owner_and_preserves_live_and_unknown(monkeypatch):
    m=recovery();live='a'*12+':123';dead='b'*12+':122';calls=[]
    def dc(*args):
        sql=args[-1];calls.append(sql)
        if sql.startswith('SELECT EXISTS'):return b't\n'
        if sql.startswith('SELECT coalesce'):return json.dumps([live,dead,'custom-host:1',None]).encode()
        return b'DELETE 1\nUPDATE 2\n'
    def run(args):
        if args[1:]==['ps','-aq']:return b'live\n'
        return json.dumps([{'State':{'Running':True,'Pid':100},'Config':{'Hostname':'a'*12}}]).encode()
    monkeypatch.setattr(Path,'read_text',lambda *a,**kw:'1 (python) '+' '.join(['S']+['0']*18+['123']))
    assert m.recover(run,dc)['recovered']==3
    assert dead in calls[-1] and live not in calls[-1] and 'custom-host' not in calls[-1]
    assert 'playback_leases' not in calls[-1] and 'link_cache' not in calls[-1]
    assert "DELETE FROM operation_leases WHERE key LIKE 'link:%'" in calls[-1]
    assert calls[1].startswith('SELECT coalesce')

def test_host_recovery_never_releases_on_failed_inventory_or_live_drain(monkeypatch):
    m=recovery();commands=[]
    def dc(*a):
        commands.append(a[-1]);return b't\n' if a[-1].startswith('SELECT EXISTS') else b'["bbbbbbbbbbbb:22"]'
    monkeypatch.setattr(Path,'read_text',lambda *a,**kw:(_ for _ in ()).throw(OSError('restart race')))
    run=lambda args:b'live' if args[1:]==['ps','-aq'] else json.dumps([{'State':{'Running':True,'Pid':1},'Config':{'Hostname':'a'*12}}]).encode()
    with pytest.raises(OSError):m.recover(run,dc)
    assert not any(x.startswith('BEGIN') for x in commands)

def test_account_and_workflow_leases_record_process_incarnation():
    from orchestrator import workflow
    a=account();j=workflow.create_job('test',{'source':'tmdb','media_type':'movie','media_id':99})
    claimed=workflow.claim('owner')
    with adapters.account_slot(a):
        with db.tx() as c:
            owner=c.execute('SELECT owner_instance FROM account_leases').fetchone()['owner_instance']
            assert ':' in owner and claimed['owner_instance']==owner

def test_singleflight_records_container_incarnation_without_changing_cache_or_limits():
    a=account();seen=[]
    def build():
        with db.tx() as c:seen.append(c.execute("SELECT owner FROM operation_leases WHERE key='link:owned-link-test'").fetchone()['owner'])
        return {'url':'https://cdn.example.test/file'}
    value,hit=link_flight.get('owned-link-test',a['id'],1,120,build)
    assert not hit and seen[0].startswith(db.owner_instance()+':') and value['url'].startswith('https://')
    with db.tx() as c:assert not c.execute("SELECT 1 FROM operation_leases WHERE key='link:owned-link-test'").fetchone()

@pytest.mark.parametrize('path,title,year',[
 ('/115-main/2025年电影/罪证子弹3 Last.Bullet.2025.2160p.NF.WEB-DL.mkv','罪证子弹3 Last Bullet',2025),
 ('/115-main/2025年电影/731(2025)中国战争片/731 [2025] 主演 某人 2160p.mkv','731',2025),
 ('/drive/10号舱里的女人 (2025) 美国惊悚恐怖片 [The.Woman.in.Cabin.10.2025.1080p]/The.Woman.in.Cabin.10.2025.mkv','10号舱里的女人',2025),
 ('/drive/危险关系 (2026)/Season 1/危险关系 - S01E09.mkv','危险关系',2026),
 ('/drive/不知恋爱的我们 (2025)/[不知戀愛的我們.內封中字].2025.WEB-DL.mkv','不知恋爱的我们',2025),
])
def test_common_library_filename_evidence(path,title,year):
    result=naming.parse(path);assert (result['title'],result['year'])==(title,year)

def test_nearest_season_confirmation_does_not_ignore_direct_conflict():
    parsed=naming.parse('/Will.and.Grace.S03-S08/Will.and.Grace.S04/Will.and.Grace.1998.S01/Will.and.Grace.1998.S01E06.mkv')
    assert (parsed['season'],parsed['episode'])==(1,6)
    assert 'manual_reason' in naming.parse('/Black.Mirror/Season 2/Black.Mirror.S01E03.mkv')

def test_filename_independently_disambiguates_equal_translated_titles():
    p={'title':'密室逃生','file_title':'The Getaway','media_type':'movie','year':2025}
    values=[{'id':1,'title':'密室逃生','original_title':'The Getaway','release_date':'2025-01-01'},
            {'id':2,'title':'密室逃生','original_title':'Another Movie','release_date':'2025-02-01'}]
    assert metadata_policy.exact(values,p,'tvmaze')==values[:1]

def test_verified_copy_url_primes_only_exact_client_and_mapping():
    a=account();rid=uuid.uuid4();client={'ua':'ExactPlayer','ip':'192.0.2.1','viewer':'v','at':int(time.time())}
    with db.tx() as c:mirror_runtime.prime_link(c,rid,a,7,'https://cdn.example/video',client)
    key=lambda ua,ip,viewer,version:digest(str(rid)+'\0'+viewer+'\0'+ua+'\0'+ip+'\0'+str(version)+'\0redirect')
    with db.tx() as c:
        assert link_flight.cached(c,key('ExactPlayer','192.0.2.1','v',7))
        for args in [('Other','192.0.2.1','v',7),('ExactPlayer','192.0.2.2','v',7),('ExactPlayer','192.0.2.1','other',7),('ExactPlayer','192.0.2.1','v',8)]:assert link_flight.cached(c,key(*args)) is None
    assert mirror_runtime.playback_client({'playback_client':seal(client)})==client
    assert mirror_runtime.playback_client({'playback_client':seal(client|{'at':int(time.time())-91})})=={}


def test_dian_disjoint_pack_ranges_keep_gaps_and_all_later_episodes():
    from orchestrator import media
    c={'kind':'cloud_share','title':'仙逆 2160p','dian_scope':'第1季 · 第 4-5 集 / 第 7-70 集 / 第 72-73 集 / 第 120 集','dian_unlocked':True}
    ident={'media_type':'tv','season':1}
    assert media.matches(c,ident|{'episode':120},['仙逆'])
    assert media.matches(c,ident|{'episode':72},['仙逆'])
    assert not media.matches(c,ident|{'episode':71},['仙逆'])
    assert not media.matches(c,ident|{'episode_start':70,'episode_end':73},['仙逆'])


def test_explicit_movie_marketing_suffix_requires_same_complete_base(monkeypatch):
    from orchestrator import title_identity
    monkeypatch.setattr(title_identity,'alternative_aliases',lambda *a:None)
    meta={'_title':'F1：狂飙飞车','original_title':'F1'}
    ident={'source':'tmdb','media_id':1,'media_type':'movie'}
    assert title_identity.compatible('F1：狂飙飞车 F1 The Movie',meta,ident)
    assert not title_identity.compatible('F1：狂飙飞车 F1 The Movie 2',meta,ident)
    assert not title_identity.compatible('F1：狂飙飞车 Avatar The Movie',meta,ident)


def test_unlisted_regional_alias_needs_independent_query_same_canonical_id(monkeypatch):
    from orchestrator import catalog,title_identity
    monkeypatch.setattr(catalog,'available',lambda:[{'id':'tmdb','configured':True}])
    monkeypatch.setattr(metadata_policy,'order',lambda:['tmdb'])
    monkeypatch.setattr(title_identity,'alternative_aliases',lambda *a:None)
    from orchestrator import media
    monkeypatch.setattr(media,'metadata',lambda *a:{'_title':'新西游记','original_name':'The New Legends of Monkey','first_air_date':'2018-01-01'})
    v={'id':71577,'name':'新西游记','original_name':'The New Legends of Monkey','first_air_date':'2018-01-01'}
    p={'title':'新猴王传奇 The New Legends of Monkey','file_title':'The New Legends of Monkey','media_type':'tv','year':2018,'season':1}
    monkeypatch.setattr(catalog,'search',lambda *a:{'items':[v]})
    ident,_=metadata_policy.match(p);assert ident['media_id']==71577
    def conflict(query,*args):
        if query=='新猴王传奇':return {'items':[v|{'id':99,'name':'新猴王传奇','original_name':'Other Movie'}]}
        return {'items':[v]}
    monkeypatch.setattr(catalog,'search',conflict)
    assert metadata_policy.match(p)[0] is None
