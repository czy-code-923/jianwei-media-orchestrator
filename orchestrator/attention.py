"""Current actionable records; historical errors stay in the audit log."""
from . import db

CATEGORIES=['replica_error','subtitles_error','task_error','channel_notification_error','recognition_manual','recognition_error','worker_error','index_error','source_error','sync_error','gateway_failover','subscription_error']

def snapshot(limit=12,after=0,oldest=False,for_bot=False):
    with db.tx() as c:
        # Bound dashboard work independently of the growing historical log.
        rows=c.execute("""WITH recent AS (
          SELECT id,category,entity,message,created_at FROM audit
          WHERE category=ANY(%s) AND id>%s AND created_at>now()-interval '1 day'
          ORDER BY id DESC LIMIT 500), latest AS (
          SELECT DISTINCT ON(category,entity,message) * FROM recent ORDER BY category,entity,message,id DESC)
          SELECT a.*,j.state AS job_state,j.archived_at AS job_archived,j.last_error,
            r.available AS resource_available,r.retired_at AS resource_retired,r.emby_item_id,
            r.labels->'recognition' AS recognition,t.state AS replica_state,t.error AS replica_error
          FROM latest a
          LEFT JOIN jobs j ON j.id=CASE WHEN a.entity~'^[0-9a-fA-F]{8}(-[0-9a-fA-F]{4}){3}-[0-9a-fA-F]{12}$' THEN a.entity::uuid END
          LEFT JOIN resources r ON r.id=CASE WHEN a.entity~'^[0-9a-fA-F]{8}(-[0-9a-fA-F]{4}){3}-[0-9a-fA-F]{12}$' THEN a.entity::uuid END
          LEFT JOIN replica_tasks t ON t.id=CASE WHEN a.entity~'^[0-9a-fA-F]{8}(-[0-9a-fA-F]{4}){3}-[0-9a-fA-F]{12}$' THEN a.entity::uuid END
          ORDER BY a.id DESC""",([v for v in CATEGORIES if not for_bot or v!='gateway_failover'],int(after))).fetchall()
    result=[]
    for row in rows:
        category=row['category']
        if category=='task_error' and (not row['job_state'] or row['job_archived'] or row['job_state'] in ('completed','cancelled') or row['last_error']!=row['message']):continue
        if category=='replica_error' and (row['replica_state']!='failed' or row['replica_error']!=row['message']):continue
        if category in ('recognition_manual','recognition_error'):
            if not row['resource_available'] or row['resource_retired'] or row['emby_item_id']:continue
            if category=='recognition_manual' and ((row['recognition'] or {}).get('state')!='manual' or (row['recognition'] or {}).get('reason')!=row['message']):continue
        result.append({key:row[key] for key in ('id','category','entity','message','created_at')})
    result.sort(key=lambda row:row['id'],reverse=not oldest)
    return {'items':result[:max(1,min(50,limit))],'total':len(result),'scanned_id':max((row['id'] for row in rows),default=int(after))}
