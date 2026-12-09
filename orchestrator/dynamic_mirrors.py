"""Local pressure signals enqueue bounded cloud copies; never copy in resolve()."""
import math,time,uuid
from fastapi import HTTPException
from psycopg.types.json import Jsonb
from . import db,replicas,play_capacity,scheduling


def family(row):return scheduling.profile(row['config'].get('driver',''))['provider']

def native(a,b):return a['config'].get('driver')==b['config'].get('driver')=='115 Cloud'

def ready_capacity(rows,viewer,allow_background=False):
    """Advisory local check only; reserve() still enforces the atomic limit."""
    with db.tx() as c:
        for r in rows:
            if r['config'].get('playback_enabled') is False or r['config'].get('playback_helper_for'):continue
            if r.get('health',{}).get('direct_backoff_until',0)>time.time():continue
            total,limit,_=play_capacity.limits(r['config']);used=play_capacity.usage(c,r['connector_id'])
            if c.execute('SELECT 1 FROM playback_leases WHERE connector_id=%s AND viewer=%s AND expires_at>now()',(r['connector_id'],viewer)).fetchone():return True
            if used['playing']<limit and (allow_background or used['playing']+used['background']<total):return True
    return False


def request(rows,viewer,urgent=False,client=None,plan_only=False,after_admission=False):
    cfg=replicas.policy()
    if not cfg.get('dynamic_enabled') or not rows:return False
    ids=list({r['connector_id'] for r in rows});chosen=None
    with db.tx() as c:
        own=c.execute('SELECT 1 FROM playback_leases WHERE viewer=%s AND connector_id=ANY(%s) AND expires_at>now()',(viewer,ids)).fetchone()
        if own and not after_admission:return False
        warming=bool(cfg.get('warm_on_play') and len(ids)==1)
        for r in rows:
            if r['config'].get('playback_enabled') is False:continue
            total,limit,_=play_capacity.limits(r['config']);used=play_capacity.usage(c,r['connector_id'])
            # A ready low-load equivalent replica is always preferred to copying.
            trigger=max(1,min(limit,int(r['config'].get('mirror_trigger') or math.ceil(limit*float(cfg.get('pressure_ratio',.8))))))
            if used['playing']<trigger and not warming:return False
            if chosen is None or used['playing']/limit>chosen[0]:chosen=(used['playing']/limit,r)
        if not chosen:return False
        if plan_only:return True
        source=chosen[1]
        reason='playback_overflow' if urgent else 'start_warmup' if warming else 'account_pressure'
        c.execute("INSERT INTO mirror_demands(source_id,reason,expires_at) VALUES(%s,%s,now()+interval '10 minutes') ON CONFLICT(source_id) DO UPDATE SET expires_at=excluded.expires_at,reason=CASE WHEN excluded.reason='playback_overflow' THEN excluded.reason ELSE mirror_demands.reason END",(source['id'],reason))
        if urgent:
            # A new foreground request may find capacity that was unavailable
            # five minutes ago. Wake its local plan, at most once per 2 seconds;
            # never reset an existing provider task's 429/authentication backoff.
            gate='mirror-demand-wake:'+str(source['id'])
            won=c.execute("INSERT INTO operation_leases(key,owner,expires_at) VALUES(%s,%s,now()+interval '2 seconds') ON CONFLICT(key) DO UPDATE SET owner=excluded.owner,expires_at=excluded.expires_at WHERE operation_leases.expires_at<now() RETURNING key",(gate,viewer)).fetchone()
            if won:c.execute('UPDATE mirror_demands SET next_run=least(next_run,now()) WHERE source_id=%s',(source['id'],))
        if client:
            from .security import seal
            value={k:str(client.get(k,''))[:1024] for k in ('ua','ip','item_id')}|{'viewer':viewer,'at':int(time.time()),'urgent':urgent}
            c.execute('UPDATE mirror_demands SET client_secret=%s WHERE source_id=%s',(seal(value),source['id']))
    return True


def targets(source,accounts,cfg):
    existing=set();ranked=[]
    with db.tx() as c:
        rows=c.execute("SELECT connector_id FROM resources WHERE emby_item_id=%s AND emby_source_id=%s AND available AND retired_at IS NULL AND verified_at IS NOT NULL AND (expires_at IS NULL OR expires_at>now())",(source['emby_item_id'],source['emby_source_id'])).fetchall();existing={r['connector_id'] for r in rows}
        if len(existing)>=int(cfg['max_replicas']):return []
        for account in accounts:
            a=account['config'];cid=account['id']
            if cid in existing or account.get('health',{}).get('ok') is False or a.get('playback_helper_for') or a.get('playback_enabled') is False or a.get('receive_mirror') is False or a.get('read_only') or a.get('deleting'):continue
            from .drive_capabilities import mode
            if mode(a) not in ('direct','auto') or not a.get('redirect_compatible') or a.get('provider_capabilities',{}).get('no_upload'):continue
            if not cfg.get('auto_targets',True) and str(cid) not in cfg['target_accounts']:continue
            if account.get('circuit_until') and account['circuit_until'].timestamp()>time.time():continue
            if account.get('health',{}).get('direct_backoff_until',0)>time.time():continue
            cloud=native(source,account)
            if not cloud and not cfg.get('allow_server_copy',False):continue
            free=account.get('health',{}).get('free_bytes')
            if free is not None and free<source['size']+int(cfg.get('min_free_gb',20))*1024**3:continue
            total,limit,_=play_capacity.limits(a);used=play_capacity.usage(c,cid)
            trigger=max(1,min(limit,int(a.get('mirror_trigger') or math.ceil(limit*float(cfg.get('pressure_ratio',.8))))))
            if used['playing']>=trigger:continue
            pending=c.execute("SELECT count(*) AS n FROM replica_tasks WHERE target_id=%s AND state NOT IN ('completed','failed','expired')",(cid,)).fetchone()['n']
            owned=c.execute("SELECT coalesce(sum(size),0) AS n FROM resources WHERE connector_id=%s AND retired_at IS NULL AND labels->>'owned_replica'='true'",(cid,)).fetchone()['n']
            pending_bytes=c.execute("SELECT coalesce(sum(r.size),0) AS n FROM replica_tasks t JOIN resources r ON r.id=t.source_id WHERE t.target_id=%s AND t.state NOT IN ('completed','failed','expired')",(cid,)).fetchone()['n']
            if owned+pending_bytes+source['size']>int(cfg.get('mirror_budget_gb',2000))*1024**3:continue
            ranked.append(((not cloud,family(source)!=family(account),(used['playing']+used['background']+pending)/limit,-float(a.get('weight',1)),max(0,float(account.get('health',{}).get('latency_ms',0)))/1000,str(cid)),account))
    return [a for _,a in sorted(ranked,key=lambda x:x[0])]


def one():
    cfg=replicas.policy()
    if not cfg.get('dynamic_enabled'):return False
    from .background_budget import busy
    with db.tx() as c:
        demand=c.execute("SELECT d.*,r.* FROM mirror_demands d JOIN resources r ON r.id=d.source_id WHERE d.expires_at>now() AND d.next_run<=now() AND r.available AND r.retired_at IS NULL AND r.verified_at IS NOT NULL AND r.emby_item_id<>'' ORDER BY (d.reason='playback_overflow' AND d.expires_at>now()+interval '510 seconds') DESC,(d.reason='playback_overflow') DESC,d.created_at LIMIT 1").fetchone()
    if not demand:return False
    from .mirror_runtime import playback_client
    current=playback_client({'playback_client':demand.get('client_secret','')})
    if busy() and not (demand['reason']=='playback_overflow' and current and current.get('urgent',True)):return False
    accounts=db.connectors('openlist');source=next((a for a in accounts if a['id']==demand['connector_id']),None)
    if not source:return False
    selected=targets(demand|{'config':source['config']},accounts,cfg)
    queued=False
    if selected:
        try:
            replicas.enqueue(demand['id'],selected[0]['id'],int(cfg['cold_retention_days']),dynamic=True,purpose='playback_pressure');queued=True
            if demand.get('client_secret'):
                from .security import unseal
                client=unseal(demand['client_secret'])
                stamp=int(client.get('at',0));priority_at=stamp if demand['reason']=='playback_overflow' and client.get('urgent',True) and 0<=time.time()-stamp<90 else 0
                with db.tx() as c:c.execute("UPDATE replica_tasks SET context=context||%s WHERE source_id=%s AND target_id=%s AND state NOT IN ('completed','failed','expired')",(Jsonb({'playback_client':demand['client_secret'],'playback_priority_at':priority_at}),demand['id'],selected[0]['id']))
        except HTTPException as error:
            db.audit('mirror_wait',str(error.detail),demand['id'])
    # No burst retry when all eligible accounts are full / unavailable.
    with db.tx() as c:
        if queued:c.execute('DELETE FROM mirror_demands WHERE source_id=%s',(demand['id'],))
        else:c.execute("UPDATE mirror_demands SET next_run=now()+interval '5 minutes' WHERE source_id=%s",(demand['id'],))
    return True
