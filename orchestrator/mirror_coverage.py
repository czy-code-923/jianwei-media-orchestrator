"""Prepare ready copies before viewers arrive; this planner reads local state only."""
import time
from fastapi import Depends
from . import db,replicas,dynamic_mirrors

def inventory():
    accounts=db.connectors('openlist');allowed={a['id'] for a in accounts if a['config'].get('playback_enabled') is not False and a['config'].get('redirect_compatible') and a.get('health',{}).get('ok') is not False and (not a.get('circuit_until') or a['circuit_until'].timestamp()<=time.time())}
    with db.tx() as c:
        rows=c.execute("SELECT * FROM resources WHERE available AND retired_at IS NULL AND verified_at IS NOT NULL AND emby_item_id<>'' AND emby_source_id<>'' AND (expires_at IS NULL OR expires_at>now()) ORDER BY coalesce((labels->>'owned_replica')::boolean,false),verified_at DESC LIMIT 20000").fetchall()
    grouped={}
    for r in rows:
        if r['connector_id'] in allowed:grouped.setdefault((r['emby_item_id'],r['emby_source_id']),[]).append(r)
    return accounts,grouped

def snapshot():
    accounts,groups=inventory();items=[]
    cfg=replicas.policy();desired=max(2,int(cfg.get('max_replicas',3)))
    eligible={a['id'] for a in accounts if not a['config'].get('playback_helper_for') and a['config'].get('playback_enabled') is not False and a['config'].get('receive_mirror') is not False and a['config'].get('redirect_compatible') and a.get('health',{}).get('ok') is not False and (not a.get('circuit_until') or a['circuit_until'].timestamp()<=time.time()) and (cfg.get('auto_targets',True) or str(a['id']) in cfg.get('target_accounts',[]))}
    desired=min(desired,max(1,len(eligible)))
    for (item,version),rows in groups.items():
        primary=next((r for r in rows if not r['labels'].get('owned_replica')),rows[0])
        items.append({'resource_id':str(primary['id']),'path':primary['path'],'item':item,'version':version,'accounts':len({r['connector_id'] for r in rows}),'desired_accounts':desired,'ready':len({r['connector_id'] for r in rows})>=max(2,desired)})
    from .play_capacity import limits
    from . import hot_pool
    return {'total':len(items),'ready':sum(r['ready'] for r in items),'items':items[:500],'pool':hot_pool.snapshot(),
            'eligible_accounts':len(eligible),'play_slots':sum(limits(a['config'])[1] for a in accounts if a['id'] in eligible),
            'note':'常备副本在观看前准备；热冷临时副本仍按各自期限处理。缺少就绪副本时不能承诺超出主盘容量的瞬时起播。'}

def one():
    cfg=replicas.policy()
    if not cfg.get('baseline_enabled'):return False
    from . import automation
    if not automation.in_window():return False
    from .background_budget import busy
    if busy():return False
    with db.tx() as c:
        if not c.execute('SELECT pg_try_advisory_xact_lock(67922139) AS ok').fetchone()['ok']:return False
        if c.execute("SELECT 1 FROM replica_tasks WHERE state NOT IN ('completed','failed','expired') LIMIT 1").fetchone():return False
    accounts,groups=inventory();by_id={a['id']:a for a in accounts}
    for rows in groups.values():
        if len({r['connector_id'] for r in rows})>=max(2,int(cfg.get('max_replicas',3))):continue
        source=next((r for r in rows if not r['labels'].get('owned_replica') and r['provider_hash']),None)
        if not source:continue
        origin=by_id.get(source['connector_id'])
        if not origin:continue
        targets=dynamic_mirrors.targets(source|{'config':origin['config']},accounts,cfg)
        for target in targets:
            with db.tx() as c:failed=c.execute("SELECT 1 FROM replica_tasks WHERE source_id=%s AND target_id=%s AND state='failed' AND updated_at>now()-interval '1 day'",(source['id'],target['id'])).fetchone()
            if failed:continue
            from fastapi import HTTPException
            try:replicas.enqueue(source['id'],target['id'],0,dynamic=True,purpose='baseline')
            except HTTPException:continue
            return True
    return False

def install(app,admin):
    @app.get('/api/replicas/coverage',dependencies=[Depends(admin)])
    def coverage():return snapshot()
