import json,time,uuid
import pytest
from psycopg.types.json import Jsonb
from orchestrator import db,sync,workflow,config,media,request_inventory as inv
from orchestrator.security import digest
from test_workflow import isolated,IDENT

def held(identity=IDENT,**changes):
    db.save_setting('request_dispatch',{'mode':'manual'})
    db.save_setting('sync_worker_stages',['waiting','completed'])
    item={'require_key':'inventory-fixture','revision':1,'status':'accepted','metadata_confirmed':True,'title':'fixture',**identity,**changes}
    with db.tx() as c:sync.ingest(item,c)
    with db.tx() as c:return c.execute('SELECT * FROM jobs').fetchone()

def imported(identity=IDENT,parent='100',available=True,proof=True):
    rid=uuid.uuid4();native=parent if identity['media_type']=='movie' else str(1000+int(identity.get('episode',1)))
    with db.tx() as c:
        c.execute('INSERT INTO resources(id,asset_key,path,size,identity,emby_item_id,available,verified_at) VALUES(%s,%s,%s,123,%s,%s,%s,now())',(rid,media.asset_key(identity),'/fixture/'+str(rid)+'.mkv',Jsonb(identity),native,available))
    if proof:
        job=workflow.create_job('imported',identity,resource_id=rid)
        with db.tx() as c:c.execute("UPDATE jobs SET state='completed',context=%s WHERE id=%s",(Jsonb({'emby_id':parent,'files':[{'id':str(rid)}]}),job['id']))
    return rid

def again():
    with db.tx() as c:
        c.execute("DELETE FROM operation_leases WHERE key='request-inventory'")
        c.execute("UPDATE jobs SET inventory_next_run=now()")

def read(job):
    with db.tx() as c:return c.execute('SELECT * FROM jobs WHERE id=%s',(job['id'],)).fetchone()

def test_movie_complete_is_passive_idempotent_and_uses_existing_outbox(monkeypatch):
    job=held();imported()
    def forbidden(*a,**k):raise AssertionError('Passive matching performed upstream IO')
    monkeypatch.setattr(media,'metadata',forbidden)
    monkeypatch.setattr(workflow,'adapter',forbidden)
    assert inv.one() and read(job)['state']=='completed'
    assert read(job)['context']['completed_by']=='local_inventory'
    with db.tx() as c:
        payloads=[r['payload'] for r in c.execute('SELECT payload FROM outbox ORDER BY sequence')]
        assert [p['stage'] for p in payloads]==['waiting','completed']
        assert payloads[-1]['media_item_id']=='100'
        assert not c.execute('SELECT 1 FROM playback_leases').fetchone()
        before=c.execute('SELECT count(*) AS n FROM outbox').fetchone()['n']
    again();assert not inv.one()
    with db.tx() as c:assert c.execute('SELECT count(*) AS n FROM outbox').fetchone()['n']==before

@pytest.mark.parametrize('change',['missing','unverified','retired','no-proof','wrong-identity','cancelled','archived','active-lease','remote-rejected','disabled'])
def test_incomplete_or_cancelled_evidence_never_completes(change):
    job=held();rid=imported(proof=change!='no-proof',available=change!='missing')
    with db.tx() as c:
        if change=='unverified':c.execute('UPDATE resources SET verified_at=NULL')
        if change=='retired':c.execute('UPDATE resources SET retired_at=now()')
        if change=='wrong-identity':c.execute("UPDATE resources SET identity=jsonb_set(identity,'{media_id}','999')")
        if change=='cancelled':c.execute('UPDATE jobs SET cancel_requested=true WHERE id=%s',(job['id'],))
        if change=='archived':c.execute('UPDATE jobs SET archived_at=now() WHERE id=%s',(job['id'],))
        if change=='active-lease':c.execute("UPDATE jobs SET lease_until=now()+interval '5 minutes' WHERE id=%s",(job['id'],))
        if change=='remote-rejected':c.execute("UPDATE requests SET status='rejected'")
    if change=='disabled':db.save_setting('request_dispatch',{'reconcile_enabled':False})
    inv.one();assert read(job)['state']=='blocked'

def test_tv_range_partial_then_complete_without_duplicate_partial_events():
    base={'source':'tmdb','media_id':333,'media_type':'tv','season':1}
    job=held(base|{'episode_start':1,'episode_end':2})
    imported(base|{'episode':1});assert inv.one()
    current=read(job);assert current['state']=='blocked' and current['progress']==50
    again();assert inv.one()
    with db.tx() as c:assert c.execute('SELECT count(*) AS n FROM outbox').fetchone()['n']==2
    imported(base|{'episode':2});again();assert inv.one()
    assert read(job)['state']=='completed'

def test_other_season_and_same_title_never_cover_a_requested_episode():
    base={'source':'tmdb','media_id':333,'media_type':'tv','season':1,'episode':167}
    job=held(base);imported(base|{'season':2});inv.one();assert read(job)['state']=='blocked'

def test_whole_season_needs_local_schedule_and_full_committed_coverage():
    base={'source':'tmdb','media_id':333,'media_type':'tv','season':1}
    job=held(base);imported(base|{'episode':1});inv.one();assert read(job)['state']=='blocked'
    data={'_identity':base,'status':'Ended','_season':{'season_number':1,'episodes':[{'episode_number':n,'air_date':'2020-01-01'} for n in [1,2]]}}
    path=config.ROOT/'metadata'/digest(media.asset_key(base))/'metadata.json';path.parent.mkdir(parents=True);path.write_text(json.dumps(data))
    again();inv.one();assert read(job)['state']=='blocked' and read(job)['progress']==50
    imported(base|{'episode':2});again();inv.one();assert read(job)['state']=='completed'

def test_pause_and_peak_do_not_prevent_safe_matching_and_never_release_downloads():
    job=held();db.save_setting('system',{'paused':True});imported();inv.one()
    assert read(job)['state']=='completed' and workflow.claim('must-not-download',manual_only=True) is None

def test_multiple_movie_versions_choose_one_valid_native_version():
    job=held();imported(parent='100');imported(parent='101');inv.one();assert read(job)['state']=='completed'

def test_incomplete_mapping_does_not_modify_files_or_requests():
    job=held();assert inv.one();assert not inv.one()
    assert read(job)['state']=='blocked'
    with db.tx() as c:
        assert c.execute('SELECT count(*) AS n FROM jobs').fetchone()['n']==1
        assert c.execute('SELECT count(*) AS n FROM outbox').fetchone()['n']==1

def test_concurrent_workers_emit_only_one_completion():
    from concurrent.futures import ThreadPoolExecutor
    job=held();imported()
    with ThreadPoolExecutor(max_workers=2) as pool:list(pool.map(lambda _:inv.one(),range(2)))
    assert read(job)['state']=='completed'
    with db.tx() as c:assert c.execute("SELECT count(*) AS n FROM outbox WHERE payload->>'stage'='completed'").fetchone()['n']==1

def test_whole_series_does_not_narrow_to_a_single_cached_season():
    base={'source':'tmdb','media_id':333,'media_type':'tv'}
    job=held(base);imported(base|{'season':1,'episode':1})
    seasons=[{'season_number':s,'episodes':[{'episode_number':1,'air_date':'2020-01-01'}]} for s in [1,2]]
    data={'_identity':base,'status':'Ended','_season':seasons[0],'_seasons':seasons}
    path=config.ROOT/'metadata'/digest(media.asset_key(job['identity']))/'metadata.json';path.parent.mkdir(parents=True);path.write_text(json.dumps(data))
    inv.one();assert read(job)['state']=='blocked' and read(job)['progress']==50

def test_stale_ongoing_schedule_remains_waiting(tmp_path):
    import os
    base={'source':'tmdb','media_id':333,'media_type':'tv','season':1}
    job=held(base);imported(base|{'episode':1})
    data={'_identity':base,'status':'Returning Series','_season':{'season_number':1,'episodes':[{'episode_number':1,'air_date':'2020-01-01'}]}}
    path=config.ROOT/'metadata'/digest(media.asset_key(base))/'metadata.json';path.parent.mkdir(parents=True);path.write_text(json.dumps(data));os.utime(path,(time.time()-86400,time.time()-86400))
    inv.one();assert read(job)['state']=='blocked'
