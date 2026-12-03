import uuid,base64
import httpx,pytest
from fastapi.testclient import TestClient
from psycopg.types.json import Jsonb
from orchestrator import db,api,metadata_policy,providers,catalog,media,gateway,scan_schedule,cloud_checks,driver_auth,cloud
from test_workflow import isolated
from test_sources_and_retention import source
from test_automation import resource,row,META

def test_exclusive_episode_images_removed_without_touching_series_or_siblings():
    from orchestrator import config,resource_delete
    folder=config.ROOT/'library'/'Show'/'Season 01';folder.mkdir(parents=True)
    for name in ['Show - S01E167-thumb.jpg','Show - S01E167.jpg','Show - S01E169-thumb.jpg','poster.jpg']:(folder/name).write_bytes(b'fixture')
    removed=resource_delete.remove_exclusive_sidecars(str(folder/'Show - S01E167.strm'))
    assert sorted(removed)==['Show - S01E167-thumb.jpg','Show - S01E167.jpg']
    assert (folder/'Show - S01E169-thumb.jpg').exists() and (folder/'poster.jpg').exists()

def test_source_priority_rejects_auxiliary_id_as_movie_id_and_adapts_new_config(monkeypatch):
    source('bangumi');source('tmdb')
    db.save_setting('metadata_policy',{'priority':['bangumi','tmdb']})
    calls=[]
    def search(q,kind,source):calls.append(source);return {'items':[{'id':12 if source=='bangumi' else 223911,'name':'仙逆'}]}
    monkeypatch.setattr(catalog,'search',search)
    monkeypatch.setattr(catalog,'resolve_aux',lambda *a:{'items':[{'id':223911,'name':'仙逆'}]})
    parsed={'title':'仙逆','media_type':'tv','season':1,'year':None}
    result,_=metadata_policy.match(parsed)
    assert result['media_id']==223911 and result['source']=='tmdb' and result['metadata_links']=={'bangumi':'12'}
    assert calls==['bangumi']
    providers.CATALOG['fixture-catalog']={'name':'fixture','types':['tv']}
    try:assert metadata_policy.order()[-1]=='fixture-catalog'
    finally:providers.CATALOG.pop('fixture-catalog')

def test_metadata_priority_only_uses_configured_type_and_falls_back_on_failure(monkeypatch):
    source('tmdb');source('tvdb');source('openlibrary');db.save_setting('metadata_policy',{'priority':['openlibrary','tvdb','tmdb']})
    calls=[]
    def search(q,kind,source):
        calls.append(source)
        if source=='tvdb':raise metadata_policy.UpstreamError('unavailable')
        return {'items':[{'id':223911,'name':'仙逆'}]}
    monkeypatch.setattr(catalog,'search',search)
    result,_=metadata_policy.match({'title':'仙逆','media_type':'tv','season':1,'year':None})
    assert result['source']=='tmdb' and calls==['tvdb','tmdb']

def test_scan_time_window_blocks_without_spending_budget(monkeypatch):
    from datetime import datetime
    from zoneinfo import ZoneInfo
    h=datetime.now(ZoneInfo('Asia/Shanghai')).hour
    source('openlist');db.save_setting('automation',{'scan_window_start':(h+1)%24,'scan_window_end':(h+2)%24})
    assert scan_schedule.claim() is None and not db.setting('scan_account_budget')

def test_reserved_headroom_keeps_existing_viewer_and_limits_only_new_viewers():
    cid=source('openlist')
    with db.tx() as c:c.execute('UPDATE connectors SET config=%s WHERE id=%s',(Jsonb({'play_max_concurrent':3,'play_reserved_slots':1,'play_max_starts':20}),cid))
    assert gateway.reserve(cid,'film','a','v') and gateway.reserve(cid,'film','b','v')
    assert not gateway.reserve(cid,'film','c','v')
    assert gateway.reserve(cid,'film','a','v')
    with db.tx() as c:c.execute("UPDATE playback_leases SET state='playing' WHERE viewer='a'")
    gateway.release(cid,'film','a')
    with db.tx() as c:assert c.execute("SELECT state FROM playback_leases WHERE viewer='a'").fetchone()['state']=='playing'

def test_normalized_load_balances_before_saturation_and_is_sticky(monkeypatch):
    accounts=[source('openlist'),source('openlist')];calls=[]
    for cid in accounts:
        with db.tx() as c:c.execute('UPDATE connectors SET config=%s WHERE id=%s',(Jsonb({'root':'/drive','redirect_compatible':True,'play_max_concurrent':4,'play_max_starts':100,'weight':1}),cid))
        resource('/drive/file.mkv',{'source':'tmdb','media_type':'movie','media_id':123},cid,'a'*40,mapped=True)
    class Cloud:
        def __init__(self,r):self.row=r
        def link(self,*a,**k):calls.append(self.row['id']);return 'https://example.com/file.mkv'
    real=httpx.Client;monkeypatch.setattr(gateway,'OpenList',Cloud);monkeypatch.setattr(gateway,'endpoint',lambda x:x)
    monkeypatch.setattr(gateway.httpx,'Client',lambda **k:real(transport=httpx.MockTransport(lambda r:httpx.Response(206,content=b'x'))))
    for v in ['a'*64,'b'*64,'c'*64,'d'*64]:gateway.choose('native','ua','ip',v,media_source_id='version')
    with db.tx() as c:counts=c.execute('SELECT connector_id,count(*) AS n FROM playback_leases GROUP BY connector_id').fetchall()
    assert sorted(r['n'] for r in counts)==[2,2]
    before=len(calls);gateway.choose('native','ua','ip','a'*64,media_source_id='version');assert len(calls)==before

def test_driver_qr_extracts_only_data_image_and_rejects_html():
    data='data:image/jpeg;base64,'+base64.b64encode(b'fixture'*30).decode()
    assert driver_auth.image('<img src="'+data+'"><script>secret</script>')==data
    assert not driver_auth.image('<img src="https://evil.invalid/key"><script>x</script>')

def test_directory_and_playback_diagnostics_do_not_double_spend_account_calls(monkeypatch):
    cid=source('openlist');calls=[]
    class Cloud:
        def __init__(self,*a):pass
        def list(self,*a):calls.append('list');return {'content':[],'total':0}
        def link(self,*a):calls.append('link');return 'https://example.com/file.mkv'
    monkeypatch.setattr(cloud_checks,'OpenList',Cloud)
    real=httpx.Client;monkeypatch.setattr(cloud_checks.httpx,'Client',lambda **k:real(transport=httpx.MockTransport(lambda r:httpx.Response(206,headers={'Content-Range':'bytes 0-0/10','Content-Type':'video/mp4'},content=b'x'))))
    api.app.dependency_overrides[api.admin]=lambda:None
    try:
        with TestClient(api.app) as client:
            h={'X-JW-Intent':'admin'}
            assert client.post('/api/cloud/accounts/'+cid+'/probe',json={'kind':'directory'},headers=h).json()['directory']
            with db.tx() as c:c.execute("UPDATE connectors SET config=config||'{\"root\":\"/drive\"}'::jsonb WHERE id=%s",(cid,))
            r=client.post('/api/cloud/accounts/'+cid+'/probe',json={'path':'/drive/file.mkv','enable_redirect':True},headers=h).json()
            assert r['direct_link'] and r['range'] and r['head'] and calls==['list','link']
            assert client.post('/api/cloud/auth/driver/'+cid+'/finish',json={},headers=h).status_code==400
            assert client.post('/api/cloud/auth/driver/'+cid,json={},headers=h).status_code==400
            assert client.put('/api/gateway/accounts/'+cid,json={'max_concurrent':2,'reserved_slots':2},headers=h).status_code==400
            assert client.put('/api/metadata/policy',json={'priority':['tmdb','tmdb']},headers=h).status_code==400
    finally:api.app.dependency_overrides.clear()
