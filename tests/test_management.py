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

def test_metadata_history_restore_preserves_media_and_rejects_stale_or_foreign_versions(tmp_path):
    from orchestrator import metadata_history
    from orchestrator.security import GuardError
    from fastapi import HTTPException
    ident={'source':'tmdb','media_id':123,'media_type':'movie'}
    root=metadata_history.directory(ident);root.mkdir(parents=True)
    first={'_identity':ident,'_title':'旧版标题','id':123,'overview':'旧版简介'}
    second=first|{'_title':'新版标题','overview':'新版简介'}
    media.atomic_write(root/'metadata.json',json.dumps(first).encode())
    media.atomic_write(root/'poster.jpg',b'old-poster')
    version=media.snapshot_metadata(root)
    media.atomic_write(root/'metadata.json',json.dumps(second).encode())
    media.atomic_write(root/'poster.jpg',b'new-poster')
    video=tmp_path/'downloads'/'source.mkv';video.write_bytes(b'untouched-video')
    before=metadata_history.history(ident)
    assert before['items'][0]['title']=='旧版标题' and before['items'][0]['poster_saved']
    result=metadata_history.restore(ident,version,before['current_sha256'])
    assert result['poster_restored'] and json.loads((root/'metadata.json').read_bytes())==first
    assert (root/'poster.jpg').read_bytes()==b'old-poster' and video.read_bytes()==b'untouched-video'
    with pytest.raises(HTTPException) as stale:
        metadata_history.restore(ident,version,before['current_sha256'])
    assert stale.value.status_code==409
    current=metadata_history.history(ident)
    metadata_history.restore(ident,result['undo_version'],current['current_sha256'])
    assert json.loads((root/'metadata.json').read_bytes())==second and (root/'poster.jpg').read_bytes()==b'new-poster'
    foreign=first|{'_identity':ident|{'media_id':999}}
    media.atomic_write(root/'history'/'1.json',json.dumps(foreign).encode())
    with pytest.raises(HTTPException) as wrong:
        metadata_history.restore(ident,'1.json',metadata_history.history(ident)['current_sha256'])
    assert wrong.value.status_code==409
    outside=tmp_path/'outside.json';outside.write_text(json.dumps(first))
    (root/'history'/'2.json').symlink_to(outside)
    with pytest.raises(GuardError):metadata_history.history(ident)
    with db.tx() as c:
        assert c.execute("SELECT count(*) AS n FROM media_operations WHERE kind='metadata_restore' AND state='completed'").fetchone()['n']==2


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
    with db.tx() as c:c.execute("INSERT INTO connectors(id,kind,name,enabled,config) VALUES(%s,'openlist','fixture',true,'{}')",(cid,))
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
    with db.tx() as c:
        c.execute('UPDATE connectors SET config=config||%s WHERE id=ANY(%s)',(Jsonb({'driver':'115 Cloud','redirect_compatible':True}),[cid1,cid2]))
        c.execute("UPDATE resources SET provider_hash=%s WHERE id=%s",('a'*40,rid))
    db.save_setting('gateway_policy',{'auto_replicate':True,'hot_threshold':2,'target_accounts':[str(cid2)]})
    copied=[];monkeypatch.setattr(replicas,'enqueue',lambda source,target,retention_days=0:copied.append((source,target)))
    replicas.plan_hot();assert copied==[(rid,cid2)]

def test_notification_caption_is_escaped_and_bounded():
    from orchestrator.notifications import caption
    text=caption({'title':'<fixture>','identity':{'media_type':'tv','season':1,'episode':166},'size':64657027},{'overview':'<&'*500,'vote_average':8.6})
    assert '&lt;fixture&gt;' in text and '61.7 MB' in text and '166' in text
    assert len(__import__('html').unescape(text))<1024

def test_account_login_requires_username_and_revokes_sessions(tmp_path):
    from orchestrator.api import app
    from orchestrator import config
    headers={'X-JW-Intent':'admin'}
    with TestClient(app) as client:
        password=(config.ROOT/'initial-admin.txt').read_text().strip()
        assert client.post('/api/login',headers=headers,json={'password':password}).status_code==401
        assert client.post('/api/login',headers=headers,json={'username':'admin','password':password}).status_code==200
        assert client.put('/api/security/account',headers=headers,json={'username':'媒体管理员','password':'incorrect'}).status_code==403
        assert client.put('/api/security/account',headers=headers,json={'username':'媒体管理员','password':password}).status_code==200
        assert client.get('/api/security').status_code==401
        assert client.post('/api/login',headers=headers,json={'username':'媒体管理员','password':password}).status_code==200

def test_queue_purge_waits_for_outbox_and_preserves_resource(tmp_path):
    from orchestrator.api import app
    from orchestrator import config,workflow,sync
    headers={'X-JW-Intent':'admin'}
    with TestClient(app) as client:
        password=(config.ROOT/'initial-admin.txt').read_text().strip()
        client.post('/api/login',headers=headers,json={'username':'admin','password':password})
        with db.tx() as c:sync.ingest({'require_key':'fixture-cleanup','revision':1,'status':'accepted','metadata_confirmed':True,'title':'fixture','source':'tmdb','media_id':123,'media_type':'movie'},c)
        with db.tx() as c:
            job=c.execute('SELECT * FROM jobs').fetchone()
            c.execute("UPDATE jobs SET state='completed' WHERE id=%s",(job['id'],))
            c.execute("INSERT INTO resources(id,asset_key,path,size) VALUES(%s,%s,'/fixture.mp4',100)",(uuid.uuid4(),job['asset_key']))
        path='/api/jobs/'+str(job['id'])
        assert client.post(path+'/archive',headers=headers,json={}).status_code==409
        with db.tx() as c:c.execute('UPDATE outbox SET sent_at=now()')
        assert client.post(path+'/archive',headers=headers,json={}).status_code==200
        assert client.delete(path,headers=headers).status_code==200
        with db.tx() as c:
            assert not c.execute('SELECT 1 FROM jobs').fetchone()
            assert c.execute('SELECT 1 FROM resources').fetchone()

def test_feed_manual_identity_preserves_original_provider_filename(monkeypatch):
    from orchestrator.api import app
    from orchestrator import config
    headers={'X-JW-Intent':'admin'}
    fid,eid=uuid.uuid4(),uuid.uuid4()
    with TestClient(app) as client:
        password=(config.ROOT/'initial-admin.txt').read_text().strip()
        client.post('/api/login',headers=headers,json={'username':'admin','password':password})
        with db.tx() as c:
            c.execute("INSERT INTO feeds(id,name,kind,provider,secret) VALUES(%s,'fixture','share','115',%s)",(fid,seal({'url':'https://115cdn.com/s/fixture'})))
            c.execute("INSERT INTO feed_entries(id,feed_id,fingerprint,title,size,state) VALUES(%s,%s,'one','166 4K.mkv',100,'review')",(eid,fid))
        response=client.post('/api/feeds/entries/'+str(eid)+'/execute',headers=headers,json={'title':'手动指定的剧名','identity':{'source':'tmdb','media_id':123,'media_type':'tv','season':1,'episode':166}})
        assert response.status_code==200
        with db.tx() as c:
            row=c.execute('SELECT * FROM feed_entries').fetchone()
            assert row['title']=='166 4K.mkv' and row['display_title']=='手动指定的剧名'
            assert row['state']=='pending' and row['manual_run'] and row['identity']['episode']==166

def test_cancel_blocked_task_is_claimable_and_stops_only_its_download(monkeypatch):
    from orchestrator import workflow
    job=workflow.create_job('fixture',{'source':'tmdb','media_id':123,'media_type':'movie'})
    with db.tx() as c:c.execute("UPDATE jobs SET state='blocked',cancel_requested=true,context=%s WHERE id=%s",(Jsonb({'candidate':{},'manual_run':True}),job['id']))
    claimed=workflow.claim('fixture-cancel',manual_only=True);assert claimed['id']==job['id']
    workflow.step(claimed)
    with db.tx() as c:assert c.execute('SELECT state FROM jobs').fetchone()['state']=='cancelled'
    calls=[]
    class QB:
        def find(self,tag):calls.append(('find',tag));return [{'hash':'owned'}]
        def stop(self,token):calls.append(('stop',token))
    monkeypatch.setattr(db,'connectors',lambda kind:[{'id':uuid.uuid4()}])
    monkeypatch.setattr(workflow,'adapter',lambda row:QB())
    workflow.stop_owned_download(job|{'context':{'candidate':{'id':'resource'}}})
    assert calls==[('find','jw-'+str(job['id'])),('stop','owned')]

def test_staging_copy_recovers_interrupted_copy_and_rejects_hardlink(tmp_path):
    from orchestrator import workflow
    from orchestrator.adapters import UpstreamError
    from orchestrator import config
    import os
    source=tmp_path/'downloads'/'fixture.mkv';source.write_bytes(b'complete-file')
    os.utime(source,(time.time()-90,time.time()-90))
    job={'id':uuid.uuid4(),'policy':{'min_free_gb':0}}
    folder=tmp_path/'staging'/str(job['id']);folder.mkdir()
    staging=folder/source.name;staging.write_bytes(b'partial')
    completed=workflow.stage_upload(job,source,source.stat().st_size)
    assert completed.read_bytes()==b'complete-file' and source.read_bytes()==b'complete-file'
    completed.unlink();os.link(source,completed)
    with pytest.raises(UpstreamError,match='硬链接'):workflow.stage_upload(job,source,source.stat().st_size)

def test_correcting_identity_does_not_reuse_stale_emby_mapping():
    from orchestrator.api import app
    from orchestrator import config
    rid=uuid.uuid4();old={'source':'tmdb','media_id':123,'media_type':'movie'}
    with TestClient(app) as client:
        password=(config.ROOT/'initial-admin.txt').read_text().strip()
        client.post('/api/login',headers={'X-JW-Intent':'admin'},json={'username':'admin','password':password})
        with db.tx() as c:c.execute("INSERT INTO resources(id,asset_key,path,size,identity,emby_item_id,emby_source_id,verified_at) VALUES(%s,'old','/fixture.mp4',100,%s,'13','source-13',now())",(rid,Jsonb(old)))
        new=old|{'media_id':456}
        assert client.post('/api/resources/'+str(rid)+'/match',headers={'X-JW-Intent':'admin'},json={'identity':new}).status_code==200
        with db.tx() as c:
            row=c.execute('SELECT * FROM resources WHERE id=%s',(rid,)).fetchone()
            assert row['identity']==new and row['emby_item_id']=='' and row['verified_at'] is None
            assert row['labels']['previous_identity']==old and row['labels']['previous_emby_item_id']=='13'

def test_seeding_source_retention_does_not_keep_verified_independent_staging(tmp_path):
    from orchestrator import workflow,config
    from orchestrator.security import digest
    import os
    identity={'source':'tmdb','media_id':123,'media_type':'movie'}
    job=workflow.create_job('fixture',identity,{'retain_seeding':True})
    source=tmp_path/'downloads'/'source.mp4';source.write_bytes(b'verified-source')
    staging=tmp_path/'staging'/'copy.mp4';staging.write_bytes(source.read_bytes())
    os.utime(staging,(time.time()-60,time.time()-60))
    rid=workflow.save_resource(job,None,str(staging),staging.stat().st_size)
    metadata=tmp_path/'metadata'/digest(media.asset_key(identity))/'metadata.json';metadata.parent.mkdir(parents=True);metadata.write_text('{}')
    job['context']={'seeding':True,'files':[{'source':str(source),'staging':str(staging)}]}
    class Drive:
        def stat(self,path):return {'size':source.stat().st_size,'is_dir':False}
    assert media.cleanup(job,str(staging),'/cloud/copy.mp4',rid,Drive())=='deleted'
    assert source.is_file() and not staging.exists()
    with db.tx() as c:assert c.execute('SELECT state FROM cleanup_receipts WHERE job_id=%s',(job['id'],)).fetchone()['state']=='deleted'
