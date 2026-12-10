import pytest,uuid
from psycopg.types.json import Jsonb
from orchestrator import db,workflow,libraries,attention
from orchestrator.adapters import Deferred
from test_workflow import isolated,IDENT
from test_dec07_features import account,mapped


@pytest.mark.parametrize('title',['周杰伦嘉年华世界巡回演唱会','林峯音樂會','Taylor Swift The Eras Tour','Queen Live at Wembley','A Concert for George'])
def test_concert_performances_have_their_own_movie_library(title):
    assert libraries.classify(IDENT,{'_title':title,'genres':[{'id':10402}],'original_language':'zh'})=='concerts'


@pytest.mark.parametrize('title',['The Concert','La La Land','演唱会幕后制作特辑'])
def test_musical_fiction_and_making_of_are_not_automatically_concerts(title):
    assert libraries.classify(IDENT,{'_title':title,'genres':[{'id':18},{'id':10402}],'original_language':'en'})!='concerts'


def test_manual_category_and_music_track_identity_remain_explicit():
    meta={'_title':'演唱会','genres':[{'id':10402}]}
    assert libraries.classify(IDENT|{'category':'chinese_movies'},meta)=='chinese_movies'
    assert libraries.classify({'media_type':'music'},meta)=='music'


def test_waiting_job_follows_same_resource_move_but_keeps_local_cleanup_receipt():
    a=account();rid=mapped(a);old='/A/Inbox/movie.mkv';new='/A/见微媒体库/华语电影/movie.mkv'
    with db.tx() as c:c.execute('UPDATE resources SET path=%s WHERE id=%s',(new,rid))
    job={'identity':IDENT,'context':{'files':[{'id':str(rid),'connector_id':str(a['id']),'path':old,'name':'movie.mkv','size':100,'source':'/data/downloads/original.mkv','staging':'/data/staging/upload.part'}]}}
    workflow.refresh_file_references(job);entry=job['context']['files'][0]
    assert entry['path']==new and entry['provider_hash']=='a'*40
    assert entry['source']=='/data/downloads/original.mkv' and entry['staging']=='/data/staging/upload.part'
    with db.tx() as c:c.execute('UPDATE resources SET size=101 WHERE id=%s',(rid,))
    with pytest.raises(Deferred):workflow.refresh_file_references(job)


def test_reference_refresh_rejects_changed_identity_and_does_not_undo_user_correction():
    a=account();rid=mapped(a);entry={'id':str(rid),'connector_id':str(a['id']),'path':'/A/old.mkv','size':100}
    job={'identity':IDENT|{'media_id':999},'context':{'files':[entry]}}
    with pytest.raises(Deferred):workflow.refresh_file_references(job)
    assert entry['path']=='/A/old.mkv'


def test_attention_deduplicates_current_failures_and_excludes_recovered_jobs():
    job=workflow.create_job('fixture',IDENT)
    with db.tx() as c:c.execute("UPDATE jobs SET last_error='missing path' WHERE id=%s",(job['id'],))
    for _ in range(4):db.audit('task_error','missing path',job['id'])
    assert attention.snapshot()['total']==1
    with db.tx() as c:c.execute("UPDATE jobs SET last_error='播放优先，稍后自动重试' WHERE id=%s",(job['id'],))
    assert attention.snapshot()['total']==0
    with db.tx() as c:c.execute("UPDATE jobs SET last_error='missing path',state='completed' WHERE id=%s",(job['id'],))
    assert attention.snapshot()['total']==0
    with db.tx() as c:assert c.execute("SELECT count(*) AS n FROM audit WHERE category='task_error'").fetchone()['n']==4


def test_attention_invalid_entity_is_safe_and_real_system_error_remains_visible():
    db.audit('worker_error','GuardError','-'*36)
    assert attention.snapshot()['total']==1
