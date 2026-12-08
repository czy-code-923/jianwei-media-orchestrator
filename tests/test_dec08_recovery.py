import pytest
from types import SimpleNamespace
from orchestrator import db,naming,sources,metadata_policy,media,catalog
from orchestrator.adapters import Deferred
from test_workflow import isolated
from test_dec07_features import account
from test_automation import resource,row,TV
from psycopg.types.json import Jsonb
import uuid


def test_unlocked_matching_pack_precedes_single_and_keeps_quality_preference():
    a=account()|{'kind':'dianying'};sid=str(a['id'])
    def candidate(key,title,size,unlocked=True):return {'source':sid,'id':key,'title':title,'size':size,'seeders':1,'kind':'cloud_share','dian_unlocked':unlocked}
    pack=candidate('pack','仙逆 S01E001-E170 2160p',100000)
    single=candidate('single','仙逆 S01E161 2160p',100)
    low=candidate('low','仙逆 S01E001-E170 1080p',1000)
    locked=candidate('locked','仙逆 S01E001-E170 2160p',1000,False)
    result=sources.rank([single,low,locked,pack],{'quality':'2160p'},{sid:a})
    assert result[0]['id']=='pack'
    assert sources.rank([single,low],{'quality':'2160p'},{sid:a})[0]['id']=='single'
    assert sources.rank([single,pack],{}, {sid:a},[sources.fingerprint(pack)])[0]['id']=='single'


def test_acquired_pack_is_reused_for_another_episode_without_site_visit(monkeypatch):
    from orchestrator import workflow,dianying
    from orchestrator.security import seal
    a=account()|{'kind':'dianying'};sid=str(a['id']);fid=uuid.uuid4()
    pack={'source':sid,'id':'unlocked-pack','title':'仙逆 S01E001-E170 2160p','size':10000,'seeders':1,'kind':'cloud_share'}
    old=workflow.create_job('仙逆',TV|{'episode':170})
    with db.tx() as c:
        c.execute('INSERT INTO feeds(id,name,kind,provider,secret,config) VALUES(%s,%s,%s,%s,%s,%s)',(fid,'collection','share','115',seal({'url':'https://115cdn.com/s/fixture123?password=abcd'}),Jsonb({})))
        c.execute('UPDATE jobs SET context=%s WHERE id=%s',(Jsonb({'candidate':pack,'dian_feed_id':str(fid)}),old['id']))
    monkeypatch.setattr(sources,'catalog',lambda:{sid:a})
    monkeypatch.setattr(sources,'query',lambda *a,**kw:pytest.fail('acquired pack must precede new search'))
    found=sources.collect(TV|{'episode':161},'仙逆',['仙逆'],{'quality':'2160p'})
    assert found[0]['id']=='unlocked-pack' and found[0]['dian_unlocked']
    provider=object.__new__(dianying.Dianying);provider.row=a
    monkeypatch.setattr(provider,'browser',lambda *a,**kw:pytest.fail('must reuse encrypted acquired URL'))
    assert provider.acquire(found[0],TV|{'episode':161}).startswith('https://115cdn.com/s/fixture123')


@pytest.mark.parametrize('season,episode',[(1,3),(3,2),(5,1)])
def test_bilingual_release_group_and_multi_season_ancestor(season,episode):
    p=naming.parse(f'/115-main/Netflix 资源合集【21.91T】/【LeagueNF】/黑镜.S01-S05.Black.Mirror.2011-2019.1080p.NF.WEB-DL.H264.AAC-LeagueNF/〖LeagueNF〗黑镜.Black.Mirror.2011.S{season:02d}.1080p.NF.WEB-DL.H264.AAC-LeagueNF/黑镜.Black.Mirror.2011.S{season:02d}E{episode:02d}.1080p.NF.WEB-DL.H264.AAC-LeagueNF.mkv')
    assert p['title']=='黑镜 Black Mirror' and p['file_title']==p['title']
    assert (p['season'],p['episode'])==(season,episode)
    assert 'manual_reason' not in p


def test_actual_season_conflicts_are_not_guessed():
    assert 'manual_reason' in naming.parse('/黑镜/Season 02/黑镜.S01E03.mkv')
    assert 'manual_reason' in naming.parse('/黑镜.S01-S05/黑镜.S06E01.mkv')


def test_movie_english_name_and_festival_year_require_provider_evidence(monkeypatch):
    parsed=naming.parse('/115-main/2024新电影/灭世男孩 (2024)/Boy Kills World 2023 2160p AMZN WEB-DL DDP5 1 H 265-BYNDR.mkv')
    assert parsed['file_title']=='Boy Kills World' and parsed['title']=='灭世男孩' and parsed['year']==2023
    value={'id':123,'title':'灭世男孩','original_title':'Boy Kills World','release_date':'2024-04-24'}
    monkeypatch.setattr(db,'connectors',lambda *a:[{}])
    monkeypatch.setattr(media,'TMDB',lambda *a:SimpleNamespace(get=lambda *a:{'results':[{'release_dates':[{'release_date':'2023-09-09T00:00:00Z'}]}]}))
    assert metadata_policy.exact([value],parsed,'tmdb')==[value]
    monkeypatch.setattr(media,'TMDB',lambda *a:SimpleNamespace(get=lambda *a:{'results':[]}))
    assert metadata_policy.exact([value],parsed,'tmdb')==[]


def test_local_metadata_queue_delay_is_not_a_provider_failure(monkeypatch):
    monkeypatch.setattr(catalog,'available',lambda:[{'id':'tmdb','configured':True}])
    monkeypatch.setattr(metadata_policy,'order',lambda:['tmdb'])
    monkeypatch.setattr(catalog,'search',lambda *a:(_ for _ in ()).throw(Deferred('local queue',retry_after=20)))
    with pytest.raises(Deferred):metadata_policy.match({'title':'黑镜','media_type':'tv','season':1})
    with db.tx() as c:assert not c.execute("SELECT 1 FROM audit WHERE category='metadata_source_fallback'").fetchone()


def test_missing_metadata_candidate_does_not_hide_valid_next_result(monkeypatch):
    from orchestrator.adapters import UpstreamError
    monkeypatch.setattr(media,'metadata',lambda *a:(_ for _ in ()).throw(UpstreamError('absent',404)))
    good={'id':42009,'name':'黑镜','original_name':'Black Mirror','first_air_date':'2011-12-04'}
    results=[{'id':262508,'name':'obsolete search entry','first_air_date':'2011-01-01'},good]
    assert metadata_policy.exact(results,{'title':'黑镜','media_type':'tv','season':1,'year':2011},'tmdb')==[good]


def test_metadata_not_found_does_not_open_account_circuit():
    from orchestrator.adapters import account_slot,UpstreamError
    a=account()
    with db.tx() as c:c.execute("UPDATE connectors SET kind='tmdb' WHERE id=%s",(a['id'],))
    a['kind']='tmdb'
    for _ in range(4):
        with db.tx() as c:c.execute('UPDATE connectors SET next_allowed=now() WHERE id=%s',(a['id'],))
        with pytest.raises(UpstreamError):
            with account_slot(a):raise UpstreamError('not found',404)
    with db.tx() as c:
        live=c.execute('SELECT failures,circuit_until FROM connectors WHERE id=%s',(a['id'],)).fetchone()
        assert live['failures']==0 and live['circuit_until'] is None


def test_bounded_probe_can_finish_behind_manual_queue_but_never_ahead_of_playback():
    from orchestrator import probe_guard
    from orchestrator.adapters import account_slot
    a=account();rid=resource('/drive/file.mkv',account=a['id'],mapped=True)
    with db.tx() as c:c.execute("INSERT INTO account_task_waiters VALUES(%s,%s,now()+interval '1 minute')",(uuid.uuid4(),a['id']))
    with probe_guard.permission('native'):
        with probe_guard.resolving(row(rid)):
            with account_slot(a):pass
            with db.tx() as c:c.execute("INSERT INTO account_waiters VALUES(%s,%s,now()+interval '1 minute')",(uuid.uuid4(),a['id']))
            with pytest.raises(Deferred):
                with account_slot(a):pass
    assert not probe_guard.active.get()
    with db.tx() as c:assert not c.execute("SELECT 1 FROM account_leases WHERE scope LIKE 'probe:%%'").fetchone()


def test_pending_equivalent_automatically_prioritizes_original_without_duplicate_strm():
    from orchestrator import workflow,duplicates
    a=account();primary=resource('/drive/a.mkv',TV,a['id'],mapped=True);second=resource('/drive/b.mkv',TV,a['id'])
    with db.tx() as c:c.execute("UPDATE resources SET provider_hash=%s,size=100,verified_at=NULL WHERE id=ANY(%s)",('a'*40,[primary,second]))
    first=workflow.create_job('original',TV,resource_id=primary);nextjob=workflow.create_job('copy',TV,resource_id=second)
    for j,rid in [(first,primary),(nextjob,second)]:
        j['context']={'files':[{'id':str(rid)}]}
        with db.tx() as c:c.execute("UPDATE jobs SET context=%s,state='importing',next_run=now()+interval '5 minutes' WHERE id=%s",(Jsonb(j['context']),j['id']))
    with pytest.raises(Deferred,match='自动恢复'):duplicates.before_import(nextjob)
    with db.tx() as c:
        original=c.execute('SELECT context,next_run<=now() AS due FROM jobs WHERE id=%s',(first['id'],)).fetchone()
        assert original['context']['dedup_dependency'] and original['due']
        assert c.execute('SELECT count(*) AS n FROM jobs').fetchone()['n']==2


def test_native_source_id_avoids_redundant_directory_walk_but_rejects_trash(monkeypatch):
    from orchestrator import cloud_mirrors
    from orchestrator.adapters import UpstreamError
    calls=[];area={'aid':1}
    class Provider:
        addition={'root_folder_id':'0'}
        def request(self,method,path,**kw):
            calls.append(path)
            return {'data':[dict(fid='12',cid='55',n='movie.mkv',s=100,sha='a'*40,**area)]}
    monkeypatch.setattr(cloud_mirrors,'Share115',lambda *a:Provider())
    source={'provider_file_id':'12','path':'/drive/movie.mkv','size':100,'provider_hash':'a'*40}
    assert cloud_mirrors.file_info(source,{'config':{'root':'/drive'}})[1]=='12'
    assert calls==['/files/get_info']
    area['aid']=120
    with pytest.raises(UpstreamError,match='正常文件区'):cloud_mirrors.file_info(source,{'config':{'root':'/drive'}})
