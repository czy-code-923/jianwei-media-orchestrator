import uuid
from concurrent.futures import ThreadPoolExecutor
from psycopg.types.json import Jsonb
from orchestrator import db,workflow,notifications
from test_workflow import isolated,IDENT
from test_automation import resource

def jobs():
    rid=resource('/drive/Movie.2024.mkv',IDENT)
    with db.tx() as c:c.execute("UPDATE resources SET provider_hash=%s WHERE id=%s",('a'*40,rid))
    db.save_setting('notifications',{'enabled':True})
    parent=workflow.create_job('film',IDENT)
    child=workflow.create_job('film',IDENT,resource_id=rid)
    for j,path in [(parent,'/drive/Inbox/Movie.mkv'),(child,'/drive/电影/Movie.mkv')]:
        j['context']={'organized':['/library/movie.strm'],'files':[{'id':str(rid),'path':path,'size':100}]}
        with db.tx() as c:c.execute('UPDATE jobs SET context=%s WHERE id=%s',(Jsonb(j['context']),j['id']))
    return parent,child,rid

def test_parent_child_and_moved_resource_announce_once_concurrently():
    parent,child,rid=jobs()
    def send(j):
        with db.tx() as c:notifications.enqueue(c,j)
    with ThreadPoolExecutor(max_workers=2) as pool:list(pool.map(send,[parent,child]))
    with db.tx() as c:assert c.execute('SELECT count(*) AS n FROM notification_outbox').fetchone()['n']==1

def test_legacy_notification_is_reused_but_force_resend_is_explicit():
    parent,child,rid=jobs()
    with db.tx() as c:
        c.execute("INSERT INTO notification_outbox(id,event_key,job_id,payload,state) VALUES(%s,'old-path-key',%s,'{}','sent')",(uuid.uuid4(),child['id']))
        notifications.enqueue(c,parent)
        assert c.execute('SELECT count(*) AS n FROM notification_outbox').fetchone()['n']==1
        notifications.enqueue(c,parent,force=True)
        assert c.execute('SELECT count(*) AS n FROM notification_outbox').fetchone()['n']==2

def test_new_version_keeps_its_own_announcement():
    parent,child,rid=jobs()
    with db.tx() as c:notifications.enqueue(c,parent)
    second=resource('/drive/Movie.2024.1080p.mkv',IDENT,size=200)
    with db.tx() as c:c.execute('UPDATE resources SET provider_hash=%s WHERE id=%s',('b'*40,second))
    child['context']['files'][0].update(id=str(second),size=200)
    with db.tx() as c:
        c.execute('UPDATE jobs SET context=%s WHERE id=%s',(Jsonb(child['context']),child['id']))
        notifications.enqueue(c,child)
        assert c.execute('SELECT count(*) AS n FROM notification_outbox').fetchone()['n']==2

def test_same_path_same_size_replacement_uses_immutable_event_proof():
    parent,child,rid=jobs()
    with db.tx() as c:
        notifications.enqueue(c,parent)
        c.execute('UPDATE resources SET provider_hash=%s WHERE id=%s',('b'*40,rid))
        notifications.enqueue(c,child)
        rows=c.execute('SELECT payload FROM notification_outbox').fetchall()
        assert len(rows)==2
        assert {r['payload']['content_proofs'][0][0] for r in rows}=={'hash:'+'a'*40,'hash:'+'b'*40}
