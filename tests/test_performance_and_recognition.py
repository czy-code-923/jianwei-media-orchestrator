import time,uuid
from pathlib import Path
import pytest
from orchestrator import db,naming,media,recognition,link_flight,observability,artwork,scan_schedule,background_budget
from orchestrator.adapters import Deferred,UpstreamError,Adapter
from orchestrator.security import GuardError,EndpointUnavailable,seal
from test_workflow import isolated
from test_automation import resource,row

@pytest.mark.parametrize('ep',[1,6,35])
@pytest.mark.parametrize('quality',['4K.HEVC.FLAC.SDR.10BIT.60FPS','2160p.WEB-DL.H265','1080p.AAC'])
def test_episode_technical_suffix_is_not_an_episode_range(ep,quality):
    p=naming.parse(f'/115-main/国产剧/逐玉/逐玉 (2026) - S01E{ep:02d} - {quality}.mp4')
    assert (p['title'],p['season'],p['episode'],p['year'])==('逐玉',1,ep,2026)
    assert not media.release_scope(f'S01E{ep:02d} - {quality}').get('pack')
    assert media.release_scope('S01E06-E20.4K')['end']==20

def test_signed_expiry_bounds_cache_and_negative_cache_stays_short():
    now=1800000000
    assert link_flight.cache_seconds({'url':f'https://cdn.example/video?t={now+150}'},600,now)==120
    assert link_flight.cache_seconds({'url':f'https://cdn.example/video?expires={now+5}'},600,now)==0
    assert link_flight.cache_seconds({'url':'https://cdn.example/unknown'},600,now)==120
    assert link_flight.cache_seconds({'direct_denied':True},600,now)==30
    assert link_flight.cache_seconds({'url':f'https://cdn.example/?Expires={now+3600}'},180,now)==180

def test_dns_wait_is_not_a_guard_failure_and_security_blocks_still_fail(monkeypatch):
    import orchestrator.adapters as adapters
    def missing(*args):raise EndpointUnavailable('域名解析失败')
    monkeypatch.setattr(adapters,'endpoint',missing)
    with pytest.raises(Deferred):Adapter({'id':uuid.uuid4(),'kind':'emby','config':{'url':'http://emby:8096'},'secret':seal({})})
    def blocked(*args):raise GuardError('出站地址被安全规则阻止')
    monkeypatch.setattr(adapters,'endpoint',blocked)
    with pytest.raises(GuardError):Adapter({'id':uuid.uuid4(),'config':{'url':'http://127.0.0.1'},'secret':seal({})})
    observability.error('scan',Deferred('限速等待'))
    observability.error('scan',Deferred('限速等待'))
    observability.error('scan',GuardError('出站地址被安全规则阻止'))
    with db.tx() as c:
        rows=c.execute('SELECT category,message FROM audit ORDER BY id').fetchall()
    assert [r['category'] for r in rows]==['worker_wait','worker_error']
    assert rows[1]['message']=='出站地址被安全规则阻止'

def test_batch_identity_preserves_each_episode_and_unique_canonical_season(monkeypatch):
    meta={'id':999,'_title':'逐玉','_seasons':[{'season_number':1,'episodes':[{'episode_number':6},{'episode_number':7}]}]}
    def metadata(identity,title):
        if identity.get('season')==2:raise UpstreamError('not found',404)
        return meta
    monkeypatch.setattr(media,'metadata',metadata)
    ids=[resource(f'/cloud/逐玉/Season 02/逐玉 - S02E{ep:02d} - 4K.mp4') for ep in (6,7)]
    body=recognition.AutoOrganize(ids=ids,identity={'source':'tmdb','media_id':999,'media_type':'tv'},organize=False)
    submitted=recognition.submit(body)
    assert recognition.one() and recognition.one()
    values=[row(r)['identity'] for r in ids]
    assert [v['episode'] for v in values]==[6,7] and all(v['season']==1 for v in values)
    with db.tx() as c:assert c.execute('SELECT state FROM resource_automation WHERE id=%s',(submitted['id'],)).fetchone()['state']=='completed'

def test_high_load_defers_scan_without_claiming_budget(monkeypatch):
    monkeypatch.setattr(background_budget,'busy',lambda:True)
    assert scan_schedule.claim() is None
    with db.tx() as c:assert not c.execute("SELECT 1 FROM settings WHERE key='scan_account_budget'").fetchone()

def test_movie_art_applies_to_every_mapped_native_item(tmp_path,monkeypatch):
    ids=[resource('/cloud/a.mkv',{'source':'tmdb','media_id':1,'media_type':'movie'}),resource('/cloud/b.mkv',{'source':'tmdb','media_id':1,'media_type':'movie'})]
    with db.tx() as c:
        for rid,item in zip(ids,['92','93']):c.execute('UPDATE resources SET emby_item_id=%s WHERE id=%s',(item,rid))
    monkeypatch.setattr(artwork,'prepare',lambda *a:tmp_path)
    seen=[];verified=[]
    monkeypatch.setattr(artwork,'sync_item',lambda e,i,*a:seen.append(i))
    monkeypatch.setattr(artwork,'require_primary',lambda e,i:verified.append(i))
    artwork.sync(None,'92',{'media_type':'movie'},[{'id':str(i)} for i in ids],{})
    assert set(seen)==set(verified)=={'92','93'}

def test_primary_verification_rejects_missing_or_landscape_poster():
    class Response:
        def json(self):return [{'ImageType':'Primary','Width':1280,'Height':720}]
    class Emby:
        def api(self,*a,**kw):return Response()
    with pytest.raises(Deferred):artwork.require_primary(Emby(),'movie')

def test_cast_queue_is_idempotent_and_persists_ssd_plan():
    from orchestrator import people
    meta={'credits':{'cast':[{'id':5,'name':'演员','character':'角色','profile_path':'/valid.jpg'}]}}
    people.enqueue('61',meta);people.enqueue('61',meta)
    with db.tx() as c:
        rows=c.execute("SELECT value FROM settings WHERE key='people_queue:61'").fetchall()
    assert len(rows)==1 and rows[0]['value']['cursor']==0
    assert b'<actor>' in media.nfo({'_title':'作品',**meta},{'source':'tmdb','media_id':1,'media_type':'movie'})

def test_native_probe_targets_requested_version_and_rejects_other_versions(monkeypatch):
    from orchestrator.adapters import Emby
    e=object.__new__(Emby);seen=[]
    class Response:
        def __init__(self,data):self.data=data
        def json(self):return self.data
    def api(method,path,**kw):
        if path=='/Users':return Response([{'Id':'owner','Policy':{'IsAdministrator':True}}])
        seen.append(kw['json'])
        return Response({'MediaSources':[{'Id':'default','MediaStreams':[{}]},{'Id':'wanted','MediaStreams':[]}]})
    monkeypatch.setattr(e,'api',api)
    with pytest.raises(Deferred):e.probe('movie','wanted')
    assert seen[0]['MediaSourceId']=='wanted' and not seen[0]['EnableTranscoding']

def test_unavailable_metadata_does_not_hold_later_files_in_batch(monkeypatch):
    ids=[resource('/cloud/unavailable.mkv'),resource('/cloud/next.mkv')]
    def identify(r):
        if r['id']==ids[0]:raise UpstreamError('资料源暂不可用',retry_after=120)
        return {'state':'manual','reason':'需要确认片名'}
    monkeypatch.setattr(recognition,'identify',identify)
    submitted=recognition.submit(recognition.AutoOrganize(ids=ids,organize=False))
    assert recognition.one() and recognition.one()
    with db.tx() as c:batch=c.execute('SELECT * FROM resource_automation WHERE id=%s',(submitted['id'],)).fetchone()
    assert batch['state']=='completed' and batch['cursor']==2
    assert {r['state'] for r in batch['results']}=={'waiting','manual'}
    assert row(ids[0])['labels']['automation_retry_at']>time.time()
