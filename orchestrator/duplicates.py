"""Do not create another native item for byte-identical, same-identity copies."""
from . import db
from .adapters import Deferred

def before_import(job):
    files=job['context'].get('files') or []
    if len(files)!=1 or job['context'].get('organized'):return False
    with db.tx() as c:
        r=c.execute('SELECT * FROM resources WHERE id=%s AND available AND retired_at IS NULL',(files[0]['id'],)).fetchone()
        if not r or not r['provider_hash'] or r['emby_item_id'] and r['verified_at']:return False
        c.execute('SELECT pg_advisory_xact_lock(hashtextextended(%s,57))',(r['asset_key']+':'+r['provider_hash']+':'+str(r['size']),))
        twins=c.execute("SELECT id,emby_item_id,verified_at,identity FROM resources WHERE id<>%s AND asset_key=%s AND provider_hash=%s AND size=%s AND available AND retired_at IS NULL AND (expires_at IS NULL OR expires_at>now())",(r['id'],r['asset_key'],r['provider_hash'],r['size'])).fetchall()
        twins=[t for t in twins if t['identity'].get('library_id')==r['identity'].get('library_id')]
        from . import recognition
        canonical=recognition.equivalent(r)
        pending=not canonical and any(t['emby_item_id'] for t in twins)
        if pending:
            # Nudge an active original once per 15 minutes. Do not silently
            # restart an explicitly cancelled, blocked or failed task.
            c.execute("""UPDATE jobs SET context=context||jsonb_build_object('dedup_dependency',true,'dedup_nudged_at',extract(epoch FROM now())::bigint),next_run=least(next_run,now())
              WHERE state NOT IN ('failed','cancelled','blocked','completed') AND id<>%s
              AND coalesce((context->>'dedup_nudged_at')::bigint,0)<extract(epoch FROM now())-900
              AND EXISTS(SELECT 1 FROM jsonb_array_elements(coalesce(jobs.context->'files','[]')) f WHERE f->>'id'=ANY(%s))""",(job['id'],[str(t['id']) for t in twins if t['emby_item_id']]))
        if not canonical and not pending and twins:
            leader=c.execute("""SELECT j.id FROM jobs j WHERE j.state NOT IN ('failed','cancelled','blocked','completed')
              AND EXISTS(SELECT 1 FROM jsonb_array_elements(coalesce(j.context->'files','[]')) f
                WHERE f->>'id'=ANY(%s)) ORDER BY j.created_at,j.id LIMIT 1""",([str(r['id'])]+[str(t['id']) for t in twins],)).fetchone()
            if leader and leader['id']!=job['id']:raise Deferred('相同身份与强散列的副本正在入库，等待复用同一STRM与原生媒体',retry_after=30)
    # Defer after committing the nudge; raising inside tx would undo it.
    if pending:raise Deferred('相同文件的原入库映射正在核实，已安排自动恢复；完成后复用同一STRM，无需重复执行',retry_after=300)
    if not canonical:return False
    from . import recognition
    result=recognition.queue_resource(r['id'],merge_only=True)
    if not result.get('merged'):return False
    with db.tx() as c:merged=c.execute('SELECT emby_item_id FROM resources WHERE id=%s',(r['id'],)).fetchone()
    job['context']['emby_id']=str(merged['emby_item_id']);job['context']['equivalent_merged']=True
    if job['identity'].get('media_type')=='tv':
        from .adapters import Emby
        accounts=db.connectors('emby')
        if accounts:
            parent=Emby(accounts[0]).find(job['identity']|{'episode':None})
            if parent:job['context']['emby_id']=str(parent[0]['Id'])
    return True
