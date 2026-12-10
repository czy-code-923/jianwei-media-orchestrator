import hashlib
import json
import posixpath
import re
import random
import uuid
from pathlib import Path
from psycopg.types.json import Jsonb
from . import config, db, media, workflow
from .adapters import OpenList

def infer_identity(path):
    from . import naming
    parsed=naming.parse(path)
    if parsed.get('manual_reason') or not parsed.get('media_id'):return None
    identity={k:parsed[k] for k in ('source','media_id','media_type')}
    if parsed['media_type']=='tv':
        if not parsed.get('season') or not parsed.get('episode'):return None
        identity.update(season=parsed['season'],episode=parsed['episode'])
    return identity

def one():
    from .scan_schedule import claim
    claimed=claim()
    if not claimed:return False
    row,cursor=claimed
    try:
        cloud=OpenList(row)
        from .scan_schedule import page_turn
        with page_turn(row):data=cloud.list(cursor['path'],cursor['page'])
        content=data.get('content')
        # OpenList 成功响应的空目录使用 content:null,total:0。
        # 缺少总数、非零总数或上游失败均不能作为空目录处理。
        if content is None and type(data.get('total')) is int and data['total']==0:
            content=[]
        if not isinstance(content,list):
            from .adapters import UpstreamError
            raise UpstreamError('网盘没有返回有效目录快照',retry_after=120)
        total=data.get('total')
        if type(total) is not int or total<0 or len(content)>100 or any(not isinstance(e,dict) or not isinstance(e.get('name'),str) or not e['name'] for e in content) or (not content and total>0):
            from .adapters import UpstreamError
            raise UpstreamError('目录分页不完整或总数无效，保留原索引并重试',retry_after=120)
    except Exception as e:
        from .security import redacted_error
        from .adapters import Deferred
        if isinstance(e,Deferred):
            with db.tx() as c:
                c.execute("UPDATE index_cursors SET next_run=now()+%s*interval '1 second',last_error=%s,lease_until=NULL WHERE connector_id=%s AND path=%s",(max(10,e.retry_after),redacted_error(e),row['id'],cursor['path']))
            return True
        attempt=cursor['failures']+1
        delay=max(60,getattr(e,'retry_after',0),min(21600,30*2**min(attempt,10)))+random.randint(0,30)
        with db.tx() as c:
            c.execute("UPDATE index_cursors SET failures=%s,last_error=%s,next_run=now()+%s*interval '1 second',lease_until=NULL WHERE connector_id=%s AND path=%s",
                      (attempt,redacted_error(e),delay,row['id'],cursor['path']))
            if attempt in (1,3,8):
                db.audit('index_error','目录索引暂未成功，保留存量资源并退避重试',row['id'],{'attempts':attempt,'retry_seconds':delay},conn=c)
        return True
    with db.tx() as c:
        from . import reconcile
        started=cursor['scan_started_at']
        if cursor['page']==1:
            started=c.execute('UPDATE index_cursors SET scan_started_at=now() WHERE connector_id=%s AND path=%s RETURNING scan_started_at',(row['id'],cursor['path'])).fetchone()['scan_started_at']
        state=cursor.get('scan_state') or {}
        previous=set(state.get('seen',[])) if cursor['page']>1 else set()
        names=[hashlib.sha256(e['name'].encode()).hexdigest() for e in content]
        seen=previous|set(names)
        # A changed/split directory or stale legacy continuation is not a
        # complete snapshot. Observe safe additions, then restart this directory
        # at a bounded interval; never infer deletion from an incomplete pass.
        consistent=(len(names)==len(set(names)) and not previous.intersection(names)
                    and (cursor['page']==1 or state.get('total')==total and state.get('page')==cursor['page']-1))
        more=cursor['page']*100<total
        complete=consistent and len(seen)==total and not more
        restart=not consistent or not more and not complete or len(seen)>100000
        for entry in content:
            name=entry.get('name','')
            if not name or '/' in name or '\\' in name or name in ('.','..'):
                continue
            path=posixpath.join(cursor['path'],name)
            if '/见微副本/' in path or path.endswith('/见微副本'):continue
            if entry.get('is_dir'):
                count=c.execute('SELECT count(*) AS n FROM index_cursors WHERE connector_id=%s',(row['id'],)).fetchone()['n']
                if count<int(db.system()['index_max_dirs']):
                    c.execute('INSERT INTO index_cursors(connector_id,path) VALUES(%s,%s) ON CONFLICT DO NOTHING',(row['id'],path))
            elif Path(name).suffix.lower() in media.VIDEO:
                reconcile.observed(c,row,path,entry)
            else:
                from . import subtitles
                subtitles.observe(c,row,path,entry)
        if complete:reconcile.missing(c,row['id'],cursor['path'],started)
        delay=120 if restart else 30 if more else max(3600,int(db.system()['index_interval']))
        saved={} if restart or complete else {'total':total,'page':cursor['page'],'seen':sorted(seen)}
        c.execute("UPDATE index_cursors SET page=%s,scan_state=%s,next_run=now()+%s*interval '1 second',last_success=now(),fingerprint=%s,failures=0,last_error=%s,lease_until=NULL WHERE connector_id=%s AND path=%s",
                  (1 if restart or not more else cursor['page']+1,Jsonb(saved),delay,
                   hashlib.sha256(json.dumps(content,sort_keys=True).encode()).hexdigest(),'分页快照变化或未完整，保留索引并重新核对本目录' if restart else '',row['id'],cursor['path']))
    # 不支持变化游标的驱动做有界低频分页对账；删除由单资源可用性复核处理。
    return True

def subscriptions(manual_only=False):
    import time
    from datetime import datetime
    from zoneinfo import ZoneInfo
    from .security import redacted_error
    with db.tx() as c:
        row=c.execute('SELECT * FROM subscriptions WHERE archived_at IS NULL AND (lease_until IS NULL OR lease_until<now()) AND (manual_requested OR (enabled AND NOT %s)) AND next_run<=now() ORDER BY next_run FOR UPDATE SKIP LOCKED LIMIT 1',(manual_only,)).fetchone()
        if not row:
            return False
        c.execute("UPDATE subscriptions SET lease_until=now()+interval '5 minutes',manual_requested=false WHERE id=%s",(row['id'],))
    try:
        identity=row['identity']
        api_interval=int(row['policy'].get('api_interval_seconds',21600))
        refresh=time.time()-float(row['policy'].get('_metadata_checked',0))>=api_interval
        meta=media.metadata(identity,row['title'],force=refresh)
        today=datetime.now(ZoneInfo('Asia/Shanghai')).date().isoformat()
        seasons=[meta['_season']] if meta.get('_season') else meta.get('_seasons',[])
        episodes=[x|{'season_number':s.get('season_number',identity.get('season',1))} for s in seasons for x in s.get('episodes',[]) if x.get('air_date') and x['air_date']<=today]
        start=int(row['policy'].get('start_episode',1))
        episodes=[x for x in episodes if int(x.get('episode_number',0))>=start]
        with db.tx() as c:
            fresh=c.execute('SELECT revision,enabled,archived_at FROM subscriptions WHERE id=%s FOR UPDATE',(row['id'],)).fetchone()
            if not fresh or fresh['archived_at'] or fresh['revision']!=row['revision']:
                c.execute('UPDATE subscriptions SET lease_until=NULL WHERE id=%s',(row['id'],));return True
            identities=[identity] if row['policy'].get('subscription_mode')=='collection' else [identity | {'season':int(ep['season_number']),'episode':int(ep['episode_number'])} for ep in episodes[:2000]]
            for ident in identities:
                from . import subscription_plan
                last=c.execute('SELECT * FROM jobs WHERE asset_key=%s ORDER BY generation DESC LIMIT 1',(media.asset_key(ident),)).fetchone()
                if last and last['state']=='cancelled' and subscription_plan.cancelled_is_current(last,row):continue
                policy=dict(row['policy'])|{'_subscription_id':str(row['id'])}
                from . import subscription_dispatch
                policy['execution_mode']=subscription_dispatch.mode(row['policy'])
                versions=subscription_plan.mapped_versions(c,ident)
                if subscription_plan.sufficient(versions,policy):continue
                if policy.get('upgrade_quality'):
                    desired=media.resolution_rank(policy.get('quality','2160p'))
                    if versions and max(media.resolution_rank(x['labels'].get('resolution','unknown')) for x in versions)<desired:policy['upgrade']=True
                if last and last['state']=='completed' and not versions:
                    if int(policy.get('_selection_revision',0))<=int(last['policy'].get('_selection_revision',0)):continue
                    # A new explicit range/refill may replace a completed task
                    # whose media was removed. Routine polling cannot re-add it.
                    policy['upgrade']=True
                created=workflow.create_job(row['title'],ident,policy,conn=c)
                c.execute("UPDATE jobs SET next_run=now() WHERE id=%s AND state='searching' AND context->>'_waiting_sources'='true'",(created['id'],))
            if refresh:c.execute('UPDATE subscriptions SET policy=policy||%s WHERE id=%s',(Jsonb({'_metadata_checked':int(time.time())}),row['id']))
            c.execute("UPDATE subscriptions SET next_run=CASE WHEN manual_requested THEN now() ELSE now()+interval_seconds*interval '1 second' END,last_error='',last_checked=now(),last_count=%s,lease_until=NULL WHERE id=%s",(len(episodes),row['id']))
            db.audit('subscription','已核实播出集数，重复剧集自动去重',row['id'],{'episodes':len(episodes)},conn=c)
    except Exception as e:
        with db.tx() as c:
            c.execute("UPDATE subscriptions SET next_run=now()+interval '30 minutes',last_error=%s,lease_until=NULL WHERE id=%s",(redacted_error(e),row['id']))
        db.audit('subscription_error',redacted_error(e),row['id'])
    return True

def main():
    import threading
    import time
    from concurrent.futures import ThreadPoolExecutor
    from . import sync
    from .security import redacted_error
    db.migrate()
    from . import share_intake
    share_intake.recover_manual_handoffs()
    from . import path_repair
    path_repair.seed_missing()
    owner='worker-'+uuid.uuid4().hex
    from . import queue_service
    queue_service.start(owner)
    last_pull=0
    last_cloud=0
    last_maintenance=0
    last_hot=0
    executor=ThreadPoolExecutor(max_workers=4,thread_name_prefix='media-task')
    cleanup_executor=ThreadPoolExecutor(max_workers=1,thread_name_prefix='source-cleanup')
    from . import mirror_service
    mirror_service.start()
    from . import primary_lifecycle
    primary_lifecycle.start()
    running={}
    def background(name,fn):
        future=running.get(name)
        if future and not future.done():return
        if future:
            try:future.result()
            except Exception as e:
                from .observability import error
                error(name,e)
        running[name]=(cleanup_executor if name=='download-source-cleanup' else executor).submit(fn)
    while True:
        try:
            if time.time()-last_pull>=max(30,db.system()['poll_seconds']):
                last_pull=time.time()
                db.save_setting('worker_seen',int(time.time()))
                try:
                    sync.pull()
                except Exception as e:
                    from .observability import error
                    error('request-sync',e)
            paused=db.system()['paused']
            from . import automation
            manual_only=paused or not automation.in_window()
            # 一个上游故障不能饿死其他调度分支。
            tasks=[sync.dispatch_one,lambda: subscriptions(manual_only=manual_only)]
            from . import feeds,notifications,replicas
            from . import path_repair
            background('feed-scan',lambda flag=manual_only: feeds.one(manual_only=flag))
            from . import share_mirrors
            background('share-probe',share_mirrors.probe_one)
            background('share-revoke',share_mirrors.cleanup_one)
            if not paused:
                from . import cloud_mirrors
                from . import mirror_coverage
                background('baseline-mirror',mirror_coverage.one)
                from . import hot_pool
                background('hot-pool',hot_pool.one)
                from . import dianying
                background('dian-signin',dianying.signin_one)
                background('dian-budget-review',dianying.reconcile_one)
                background('mirror-identity-warmup',cloud_mirrors.warm_identity_one)
                background('cloud-mirror-cleanup',cloud_mirrors.cleanup_one)
                background('replica-expiry',replicas.expire_one)
                from . import libraries
                background('library-folders',libraries.sync_one)
            from . import resource_delete
            background('resource-delete',resource_delete.one)
            from . import seed_sources
            background('download-source-cleanup',seed_sources.one)
            from . import mappings
            background('mapping-check',mappings.one)
            from . import subtitles
            background('subtitle-sidecars',subtitles.one)
            # Passive local evidence reconciliation is safe during a download
            # hold, global pause or peak window. It never dispatches transfers.
            from . import request_inventory
            background('request-inventory',request_inventory.one)
            from . import people
            if not manual_only:background('people-artwork',people.one)
            from . import recognition
            from . import automation
            background('automatic-import',automation.one)
            background('automation-alerts',automation.alert_one)
            if not manual_only:background('equivalent-copies',recognition.alias_one)
            tasks.append(notifications.one)
            if not manual_only and time.time()-last_hot>=60:
                last_hot=time.time();tasks.append(replicas.plan_hot)
            if time.time()-last_maintenance>=3600:
                from . import records
                last_maintenance=time.time()
                tasks.append(records.maintain)
            if time.time()-last_cloud>=60:
                from . import cloud
                last_cloud=time.time()
                tasks.append(cloud.reconcile)
                tasks.append(workflow.stop_seeding_if_disabled)
            if not paused:
                tasks.append(one)
            for task in tasks:
                try:
                    task()
                except Exception as e:
                    from .observability import error
                    error(getattr(task,'__name__','scheduler-step'),e)
        except Exception as e:
            from .observability import error
            error('scheduler-loop',e)
        time.sleep(3)

if __name__=='__main__':
    main()
