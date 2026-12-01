import hashlib,hmac,json,time,uuid
from concurrent.futures import ThreadPoolExecutor
import pytest
from psycopg.types.json import Jsonb
from fastapi.testclient import TestClient
from orchestrator import db,media
from test_workflow import isolated
from orchestrator.security import seal
from orchestrator.management import verify_otp
from orchestrator.feeds import identify,parse_rss

def test_xian_ni_matches_verified_english_alias_and_exact_episode():
    identity={'source':'tmdb','media_id':223911,'media_type':'tv','season':1,'episode':169,'year':'2023'}
    candidate={'title':'Renegade Immortal S01E169 2160p TX WEB-DL AAC2.0 H.265-MWeb'}
    assert media.matches(candidate,identity,['仙逆','Renegade Immortal'])
    assert media.matches(candidate|{'alt_title':'仙逆 第169集'},identity,['仙逆'])
    assert not media.matches(candidate|{'title':'Renegade Immortal S01E168 2160p'},identity,['Renegade Immortal'])
    assert not media.matches(candidate|{'title':'Other Show S01E169 2160p'},identity,['仙逆','Renegade Immortal'])

def test_share_detection_and_bounded_rss():
    assert identify('https://115cdn.com/s/example?password=redacted')['provider']=='115'
    assert identify('https://drive.google.com/file/d/example/view')['provider']=='google'
    assert identify('https://tenant.sharepoint.com/:f:/example')['provider']=='onedrive'
    assert identify('https://115cdn.com.attacker.example/rss')['provider']=='rss'
    with pytest.raises(ValueError):identify('http://115cdn.com/s/example')
    entries=parse_rss(b'<rss><channel><item><title>Fixture</title><guid>one</guid><enclosure url="https://pt.example/file.torrent" length="100"/></item></channel></rss>')
    assert entries[0]['size']==100 and entries[0]['guid']=='one'
    with pytest.raises(ValueError):parse_rss(b'<!DOCTYPE x [<!ENTITY a "evil">]><rss/>')

def test_totp_rfc_vector():
    assert verify_otp('GEZDGNBVGY3TQOJQGEZDGNBVGY3TQOJQ','287082',at=59)
    assert not verify_otp('GEZDGNBVGY3TQOJQGEZDGNBVGY3TQOJQ','000000',at=59)

def test_playback_slots_atomic_and_window_budget():
    from orchestrator.gateway import reserve,release
    cid=uuid.uuid4()
    with db.tx() as c:c.execute("INSERT INTO connectors(id,kind,name,enabled,config) VALUES(%s,'openlist','fixture',true,%s)",(cid,Jsonb({'play_max_concurrent':2,'play_window_seconds':60,'play_max_starts':2})))
    with ThreadPoolExecutor(max_workers=5) as pool:accepted=list(pool.map(lambda i:reserve(cid,'same-episode',str(i)),range(5)))
    assert sum(accepted)==2
    with db.tx() as c:
        active=c.execute('SELECT * FROM playback_leases').fetchall()
        assert len(active)==2
    assert reserve(cid,'same-episode',active[0]['viewer'])
    for row in active:release(cid,'same-episode',row['viewer'])
    assert not reserve(cid,'same-episode','new-viewer')

def test_management_bridge_is_signed_and_replay_protected():
    from orchestrator.api import app
    with TestClient(app) as client:
        secret='fixture-admin-bridge-secret-at-least-32-characters'
        db.save_setting('admin_bridge_secret',seal({'token':secret}))
        path='/api/security';stamp=str(int(time.time()));nonce=uuid.uuid4().hex
        text='\n'.join([stamp,nonce,'1','GET',path,hashlib.sha256(b'').hexdigest()])
        headers={'X-JW-Admin-Time':stamp,'X-JW-Admin-Nonce':nonce,'X-JW-Admin-Id':'1','X-JW-Admin-Signature':hmac.new(secret.encode(),text.encode(),hashlib.sha256).hexdigest()}
        assert client.get(path,headers=headers).status_code==200
        assert client.get(path,headers=headers).status_code==409
        assert client.get(path,headers=headers|{'X-JW-Admin-Signature':'forged'}).status_code==403

def test_media_size_lookup_requires_gateway_secret():
    from orchestrator.gateway import app
    cid=uuid.uuid4()
    db.save_setting('gateway_secret',seal({'token':'fixture-gateway-key-with-more-than-32-chars'}))
    with db.tx() as c:
        c.execute("INSERT INTO connectors(id,kind,name,config) VALUES(%s,'openlist','fixture','{}')",(cid,))
        c.execute("INSERT INTO resources(id,asset_key,connector_id,path,size,emby_item_id,verified_at) VALUES(%s,'fixture',%s,'/movie.mp4',64657027,'13',now())",(uuid.uuid4(),cid))
    with TestClient(app) as client:
        assert client.post('/internal/media-info',json={'ids':['13']}).status_code==403
        response=client.post('/internal/media-info',json={'ids':['13']},headers={'X-JW-Resolver':'fixture-gateway-key-with-more-than-32-chars'})
        assert response.status_code==200 and response.json()['items']['13']['size']==64657027

def test_numeric_filename_only_uses_explicit_identity():
    assert media.entry_name('166 4K.mkv',{'media_type':'tv','season':1,'episode':166},'已确认片名').endswith('.mkv')
    assert 'S01E166' in media.entry_name('166 4K.mkv',{'media_type':'tv','season':1,'episode':166},'已确认片名')
    assert media.entry_name('166 4K.mkv',{'media_type':'tv','season':1},'待匹配')=='166 4K.mkv'

def test_torrent_payload_budget_rejects_traversal_and_malformed():
    from orchestrator.adapters import torrent_payload_size,UpstreamError
    assert torrent_payload_size(b'd4:infod6:lengthi1024e4:name5:a.mkvee')==1024
    for raw in [b'd4:infoi3ee',b'd4:infod6:lengthi1024e4:name2:..ee',b'd4:infod6:lengthi-1e4:name5:a.mkvee']:
        with pytest.raises(UpstreamError):torrent_payload_size(raw)

def test_playback_events_do_not_invent_sessions_and_release_on_stop():
    from orchestrator.gateway import app,reserve
    token='fixture-gateway-key-with-more-than-32-chars';viewer='a'*64;cid=uuid.uuid4()
    db.save_setting('gateway_secret',seal({'token':token}))
    with db.tx() as c:c.execute("INSERT INTO connectors(id,kind,name,config) VALUES(%s,'openlist','fixture','{}')",(cid,))
    with TestClient(app) as client:
        payload={'viewer':viewer,'item_id':'13','event':'start'};headers={'X-JW-Resolver':token}
        assert client.post('/internal/playback',json=payload).status_code==403
        assert client.post('/internal/playback',json=payload,headers=headers).status_code==200
        with db.tx() as c:assert c.execute('SELECT count(*) AS n FROM playback_leases').fetchone()['n']==0
        assert reserve(cid,'13',viewer,'version-a')
        client.post('/internal/playback',json=payload,headers=headers)
        with db.tx() as c:
            row=c.execute('SELECT * FROM playback_leases').fetchone()
            assert row['state']=='playing' and row['media_source_id']=='version-a'
        client.post('/internal/playback',json=payload|{'event':'stop'},headers=headers)
        with db.tx() as c:assert not c.execute('SELECT 1 FROM playback_leases').fetchone()

def test_share_unknown_identity_transfers_without_false_import(monkeypatch):
    from orchestrator import feeds
    fid=uuid.uuid4();cid=uuid.uuid4();eid=uuid.uuid4()
    row={'id':cid,'config':{'root':'/drive'},'secret':''}
    monkeypatch.setattr(db,'connectors',lambda kind=None:[row])
    class Provider:
        def __init__(self,row):pass
        def destination(self,feed):return '123','/drive/subscription'
    class Drive:
        def __init__(self,row):pass
        def stat(self,path):return {'size':100,'is_dir':False}
    monkeypatch.setattr(feeds,'Share115',Provider);monkeypatch.setattr(feeds,'OpenList',Drive)
    monkeypatch.setattr(feeds.workflow,'create_job',lambda *args,**kwargs:pytest.fail('must not invent identity'))
    with db.tx() as c:
        c.execute("INSERT INTO feeds(id,name,kind,provider,secret) VALUES(%s,'fixture','share','115',%s)",(fid,seal({'url':'https://115cdn.com/s/fixture'})))
        c.execute("INSERT INTO feed_entries(id,feed_id,fingerprint,title,secret,size) VALUES(%s,%s,'one','166 4K.mkv',%s,100)",(eid,fid,seal({'fid':'1','share_code':'fixture','receive_code':'code'})))
        entry=c.execute('SELECT * FROM feed_entries WHERE id=%s',(eid,)).fetchone()
    feeds.transfer_entry(entry|{'config':{'target_account':str(cid),'auto_import':True},'kind':'share','feed_name':'fixture'})
    with db.tx() as c:
        saved=c.execute('SELECT * FROM feed_entries WHERE id=%s',(eid,)).fetchone()
        assert saved['state']=='transferred' and saved['job_id'] is None

def test_replica_cleanup_requires_durable_proof(monkeypatch,tmp_path):
    from orchestrator import replicas
    from orchestrator.adapters import UpstreamError
    cid1,cid2,rid=uuid.uuid4(),uuid.uuid4(),uuid.uuid4()
    with db.tx() as c:
        for cid in (cid1,cid2):c.execute("INSERT INTO connectors(id,kind,name,enabled,config) VALUES(%s,'openlist','fixture',true,%s)",(cid,Jsonb({'root':'/drive','url':'https://example.test'})))
        c.execute("INSERT INTO resources(id,asset_key,connector_id,path,size,emby_item_id,verified_at) VALUES(%s,'fixture',%s,'/drive/test.mp4',100,'13',now())",(rid,cid1))
    monkeypatch.setattr(replicas,'OpenList',lambda row:object())
    with pytest.raises(UpstreamError,match='凭证'):replicas.step({'id':uuid.uuid4(),'source_id':rid,'target_id':cid2,'context':{},'state':'cleaning'})

def test_hot_replica_planning_keeps_media_version(monkeypatch):
    from orchestrator import replicas
    cid1,cid2,rid=uuid.uuid4(),uuid.uuid4(),uuid.uuid4()
    with db.tx() as c:
        for cid in (cid1,cid2):c.execute("INSERT INTO connectors(id,kind,name,enabled,config) VALUES(%s,'openlist','fixture',true,'{}')",(cid,))
        for source_id,version in [(rid,'watched-version'),(uuid.uuid4(),'newer-other-version')]:
            c.execute("INSERT INTO resources(id,asset_key,connector_id,path,size,emby_item_id,emby_source_id,verified_at) VALUES(%s,'fixture',%s,%s,100,'13',%s,now())",(source_id,cid1,'/drive/'+version,version))
        for viewer in ('one','two'):c.execute("INSERT INTO playback_leases(viewer,item_id,connector_id,media_source_id,state,expires_at) VALUES(%s,'13',%s,'watched-version','playing',now()+interval '1 minute')",(viewer,cid1))
    db.save_setting('gateway_policy',{'auto_replicate':True,'hot_threshold':2,'target_accounts':[str(cid2)]})
    copied=[];monkeypatch.setattr(replicas,'enqueue',lambda source,target:copied.append((source,target)))
    replicas.plan_hot();assert copied==[(rid,cid2)]

def test_notification_caption_is_escaped_and_bounded():
    from orchestrator.notifications import caption
    text=caption({'title':'<fixture>','identity':{'media_type':'tv','season':1,'episode':166},'size':64657027},{'overview':'<&'*500,'vote_average':8.6})
    assert '&lt;fixture&gt;' in text and '61.7 MB' in text and '166' in text
    assert len(__import__('html').unescape(text))<1024
