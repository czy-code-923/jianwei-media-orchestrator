"""API 同步与事务发件箱。两套后台不共享数据库。"""
import uuid
from urllib.parse import quote
from psycopg.types.json import Jsonb
from . import db, workflow
from .adapters import adapter, UpstreamError
from .security import digest, redacted_error

def ingest(item, c):
    c.execute("SELECT pg_advisory_xact_lock(hashtextextended('request-dispatch-policy',0))")
    # The existing production API serializes enum statuses in uppercase.
    # Persist one canonical form for quotas, cancellation and event emission.
    item=dict(item,status=str(item['status']).lower(),source=str(item.get('source','')).lower(),media_type=str(item.get('media_type','')).lower())
    key=item['require_key']
    previous=c.execute('SELECT * FROM requests WHERE require_key=%s FOR UPDATE',(key,)).fetchone()
    if previous and int(item['revision'])<previous['revision']:
        return
    active=item['status'] in ('accepted','downloading')
    job=None
    supported=item.get('source') in ('tmdb','tvdb') and item.get('metadata_confirmed')
    purged=bool(previous and not previous['job_id'] and previous.get('job_record_state'))
    if purged:
        tracking=item.get('tracking',{})
        explicit_retry=active and int(item['revision'])>previous['revision'] and not tracking.get('job_id')
        if explicit_retry:
            c.execute("UPDATE requests SET job_record_state='',job_record_id=NULL,archived_at=NULL WHERE require_key=%s",(key,))
            purged=False
        else:item=dict(item,dispatch_note='关联任务记录已删除；保留原执行结果，不会因同步自动重新下单')
    if active and not supported:
        item=dict(item,dispatch_note='请在原后台确认 TMDB / TVDB 编号后执行；当前请求保留，不会阻塞其他求片')
        if not previous or not previous['payload'].get('dispatch_note'):
            db.audit('metadata_pending',item['dispatch_note'],key,conn=c)
    if active and supported and not purged:
        identity={k:item[k] for k in ('source','media_id','media_type','season','year','episode','episode_start','episode_end') if k in item and item[k] not in (None,'',0)}
        if previous and previous['job_id']:
            job=c.execute('SELECT * FROM jobs WHERE id=%s',(previous['job_id'],)).fetchone()
            if item.get('tracking',{}).get('job_id','') not in ('',str(previous['job_id'])):
                db.audit('sync_conflict','求片被其他工作器接管，暂停本地同步',key,conn=c)
                return
            if job['state'] in ('failed','cancelled') and not item.get('tracking',{}).get('job_id'):
                job=None
        requester=str(item.get('requester_id','legacy'))
        quota=int(db.system()['user_active_quota'])
        active_count=c.execute("SELECT count(*) AS n FROM requests WHERE requester=%s AND status IN ('accepted','downloading') AND job_id IS NOT NULL AND require_key<>%s",(requester,key)).fetchone()['n']
        if not job and (quota<=0 or active_count<quota):
            dispatch=dispatch_policy()
            job=workflow.create_job(item['title'],identity,{'execution_mode':'auto','_request_origin':True,**{k:dispatch[k] for k in ('source_mode','site_ids')}},conn=c,hold_for_dispatch=dispatch['mode']=='manual')
        elif not job:
            db.audit('quota','用户活动求片配额已满，等待前序任务结束',key,conn=c)
    c.execute('INSERT INTO requests(require_key,job_id,revision,sequence,remote_job,requester,status,payload) VALUES(%s,%s,%s,%s,%s,%s,%s,%s) ON CONFLICT(require_key) DO UPDATE SET job_id=COALESCE(excluded.job_id,requests.job_id),revision=greatest(requests.revision,excluded.revision),remote_job=excluded.remote_job,status=excluded.status,payload=excluded.payload,updated_at=now()',
              (key,job['id'] if job else None,int(item['revision']),int(item.get('tracking',{}).get('sequence',0)),
               item.get('tracking',{}).get('job_id',''),str(item.get('requester_id','legacy')),item['status'],Jsonb(item)))
    if job and (not previous or previous['job_id']!=job['id']):
        c.execute("UPDATE outbox SET sent_at=now(),last_error='已被新一轮任务取代' WHERE require_key=%s AND job_id<>%s AND sent_at IS NULL",(key,job['id']))
        c.execute('UPDATE requests SET sequence=%s WHERE require_key=%s',(int(item.get('tracking',{}).get('sequence',0)),key))
        if job['context'].get('dispatch_hold'):workflow.emit(c,job,'searching',0,'已同步，等待管理员匹配已有网盘资源或执行下载；尚未下单')
        else:workflow.emit(c,job,job['state'],job['progress'],workflow.LABEL.get(job['state'],'求片已接收'))
    if not active and previous and previous['job_id']:
        others=c.execute("SELECT count(*) AS n FROM requests WHERE job_id=%s AND status IN ('accepted','downloading')",(previous['job_id'],)).fetchone()['n']
        if others==0:
            c.execute("UPDATE jobs SET cancel_requested=true WHERE id=%s AND state NOT IN ('completed','failed','cancelled')",(previous['job_id'],))
        c.execute("UPDATE outbox SET sent_at=now(),last_error='管理员已撤回或结束请求' WHERE require_key=%s AND sent_at IS NULL",(key,))

def dispatch_policy():
    from .sources import normalize
    default=normalize(db.setting('policy',{}))
    return {'mode':'auto','reconcile_enabled':True,'reconcile_seconds':120,**{k:default[k] for k in ('source_mode','site_ids')}}|db.setting('request_dispatch',{})

def pull():
    rows=db.connectors('twilight')
    if not rows:
        return
    upstream=adapter(rows[0])
    import time
    info=upstream.api('GET','/api/v2/integrations/media-worker')
    db.save_setting('sync_worker_stages',info.get('request_stages',[]))
    db.save_setting('gateway_head_metadata_supported',bool(info.get('head_metadata')))
    if info.get('request_limits'):
        db.save_setting('sync_limits',info['request_limits']|{'source':'user-management','synced_at':int(time.time())})
    for page in range(1,101):
        data=upstream.api('GET','/api/v2/integrations/media-requests',params={'page':page})
        for item in data.get('items',[]):
            item.setdefault('status','downloading' if item.get('tracking',{}).get('stage') in ('downloading','importing') else 'accepted')
            with db.tx() as c:
                ingest(item,c)
        if not data.get('has_next'):
            break
    # 单条终态对账，队列中消失不等于取消；请求失败时保留原状态。
    with db.tx() as c:
        outstanding=c.execute("SELECT require_key FROM requests WHERE status IN ('accepted','downloading') ORDER BY updated_at LIMIT 30").fetchall()
    for old in outstanding:
        try:data=upstream.api('GET','/api/v2/integrations/media-requests/'+quote(old['require_key'],safe=''))
        except UpstreamError as error:
            if error.status==404:
                with db.tx() as c:
                    prior=c.execute('SELECT * FROM requests WHERE require_key=%s FOR UPDATE',(old['require_key'],)).fetchone()
                    if prior:
                        c.execute("UPDATE requests SET status='deleted',payload=payload||'{\"dispatch_note\":\"原用户后台记录已删除，停止该请求回传；共享任务按其他有效请求继续\"}',updated_at=now() WHERE require_key=%s",(old['require_key'],))
                        c.execute("UPDATE outbox SET sent_at=now(),last_error='原用户后台已删除求片' WHERE require_key=%s AND sent_at IS NULL",(old['require_key'],))
                        if prior['job_id'] and not c.execute("SELECT 1 FROM requests WHERE job_id=%s AND status IN ('accepted','downloading')",(prior['job_id'],)).fetchone():c.execute("UPDATE jobs SET cancel_requested=true WHERE id=%s AND state NOT IN ('completed','failed','cancelled')",(prior['job_id'],))
                continue
            db.audit('sync_error','单条求片核对暂未完成，保留原状态并继续其他请求',old['require_key'])
            continue
        item=data.get('item',data)
        with db.tx() as c:
            ingest(item,c)

def dispatch_one():
    rows=db.connectors('twilight')
    if not rows:
        return False
    upstream=adapter(rows[0])
    # 每条请求串行发件；拿着行锁确认远端 CAS，其他请求可独立推进。
    with db.tx() as c:
        item=c.execute("SELECT o.* FROM outbox o WHERE sent_at IS NULL AND next_run<=now() AND NOT EXISTS(SELECT 1 FROM outbox older WHERE older.require_key=o.require_key AND older.sequence<o.sequence AND older.sent_at IS NULL) ORDER BY next_run FOR UPDATE SKIP LOCKED LIMIT 1").fetchone()
        if not item:
            return False
        req=c.execute('SELECT * FROM requests WHERE require_key=%s FOR UPDATE',(item['require_key'],)).fetchone()
        if req['status'] not in ('accepted','downloading'):
            c.execute("UPDATE outbox SET sent_at=now(),last_error='求片已结束' WHERE id=%s",(item['id'],))
            return True
        try:
            payload=item['payload'] | {'revision':req['revision']}
            response=upstream.api('POST','/api/v2/integrations/media-requests/'+quote(item['require_key'],safe='')+'/events',json=payload)
            c.execute('UPDATE outbox SET sent_at=now(),last_error=%s WHERE id=%s',('',item['id']))
            c.execute('UPDATE requests SET revision=%s,status=%s,remote_job=%s,updated_at=now() WHERE require_key=%s',
                      (response['revision'],str(response['status']).lower(),str(item['job_id']),item['require_key']))
        except Exception as e:
            attempts=item['attempts']+1
            wait=max(60,getattr(e,'retry_after',0),min(21600,30*2**min(attempts,9)))
            c.execute("UPDATE outbox SET attempts=%s,next_run=now()+%s*interval '1 second',last_error=%s WHERE id=%s",(attempts,wait,redacted_error(e),item['id']))
            if attempts in (3,8,20):
                db.audit('sync_error','求片状态同步暂未确认，将保留事件并继续对账',req['require_key'],{'attempts':attempts},conn=c)
    return True
