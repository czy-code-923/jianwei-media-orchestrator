"""Confirmed primary removal withdraws owned mirrors; errors never mean delete."""
import json,time,uuid,threading
from psycopg.types.json import Jsonb
from . import db
from .security import seal,digest


def touch(rows):
    from .replicas import policy
    cfg=policy()
    if not cfg.get('primary_delete_cascade'):return
    ids=set()
    for row in rows:
        value=row['labels'].get('strm_anchor') or row['labels'].get('replica_of') or row['id']
        try:ids.add(uuid.UUID(str(value)))
        except ValueError:continue
    with db.tx() as c:
        for rid in ids:
            c.execute("INSERT INTO operation_leases(key,owner,expires_at) VALUES(%s,'presence-watch',now()+interval '1 hour') ON CONFLICT(key) DO UPDATE SET expires_at=excluded.expires_at",('presence-watch:'+str(rid),))


def watch():
    from .replicas import policy
    from . import path_repair
    cfg=policy()
    if not cfg.get('primary_delete_cascade'):return
    with db.tx() as c:
        rows=c.execute("SELECT r.id FROM operation_leases w JOIN resources r ON w.key='presence-watch:'||r.id::text WHERE w.owner='presence-watch' AND w.expires_at>now() AND r.retired_at IS NULL AND r.labels->>'primary_deleted' IS NULL ORDER BY w.expires_at DESC LIMIT 30").fetchall()
        for row in rows:
            gate=c.execute("INSERT INTO operation_leases(key,owner,expires_at) VALUES(%s,'presence-check',now()+%s*interval '1 second') ON CONFLICT(key) DO UPDATE SET expires_at=excluded.expires_at WHERE operation_leases.expires_at<now() RETURNING key",('presence-check:'+str(row['id']),int(cfg.get('primary_check_seconds',120)))).fetchone()
            if gate:path_repair.enqueue(row,conn=c,cooldown=int(cfg.get('primary_check_seconds',120)))


def confirmed_missing(resource):
    from .replicas import policy
    if not policy().get('primary_delete_cascade') or resource['labels'].get('owned_replica'):return False
    with db.tx() as c:
        current=c.execute('SELECT * FROM resources WHERE id=%s FOR UPDATE',(resource['id'],)).fetchone()
        if not current or current['available'] or current['path']!=resource['path']:return False
        if current['labels'].get('primary_deleted'):return True
        if c.execute("SELECT 1 FROM replica_tasks WHERE source_id=%s AND state NOT IN ('completed','failed','expired') AND lease_until>now()",(resource['id'],)).fetchone():
            from .adapters import Deferred
            raise Deferred('等待正在执行的副本步骤让出，再联动撤下',retry_after=15)
        group=c.execute("SELECT * FROM resources r WHERE id=%s OR (labels->>'owned_replica'='true' AND emby_item_id=%s AND emby_source_id=%s AND size=%s AND provider_hash=%s AND EXISTS(SELECT 1 FROM replica_tasks t WHERE t.source_id=%s AND t.context->>'resource_id'=r.id::text)) FOR UPDATE",(resource['id'],resource['emby_item_id'],resource['emby_source_id'],resource['size'],resource['provider_hash'],resource['id'])).fetchall()
        ids=[r['id'] for r in group];accounts=list({r['connector_id'] for r in group if r['connector_id']})
        stamp={'primary_deleted':str(resource['id']),'primary_deleted_at':int(time.time())}
        c.execute('UPDATE resources SET available=false,mapping_version=mapping_version+1,labels=labels||%s WHERE id=ANY(%s)',(Jsonb(stamp),ids))
        c.execute('DELETE FROM link_cache WHERE connector_id=ANY(%s)',(accounts,))
        c.execute('DELETE FROM mirror_demands WHERE source_id=ANY(%s)',(ids,))
        c.execute("UPDATE replica_tasks SET state='failed',error='原始主资源已确认删除，停止新增副本',lease_until=NULL WHERE source_id=ANY(%s) AND state NOT IN ('completed','failed','expired')",(ids,))
        for row in group:c.execute('INSERT INTO resource_suppressions(key) VALUES(%s) ON CONFLICT DO NOTHING',(digest(str(row['connector_id'])+'\0'+row['path']),))
        plan=json.loads(json.dumps(group,default=str))
        # Deleting a cloud file does not authorize deleting unrelated equal files.
        # Only the verified absent primary and task-owned copies are in this plan.
        key=uuid.uuid4()
        c.execute('INSERT INTO resource_deletions(id,resource_id,secret) VALUES(%s,%s,%s)',(key,resource['id'],seal({'resources':plan,'absent_primary':str(resource['id'])})))
        db.audit('primary_deleted','主资源已确认删除，托管副本退出调度并排队安全清理；定向刷新原季目录',resource['id'],{'copies':len(group)-1},conn=c)
    return True


def serve():
    from . import path_repair,background_budget,observability
    stop=threading.Event()
    while not stop.wait(2):
        try:
            if background_budget.busy():continue
            watch();path_repair.one()
        except Exception as error:observability.error('primary-presence',error)


def start():
    thread=threading.Thread(target=serve,name='resource-presence',daemon=True);thread.start()
    return thread
