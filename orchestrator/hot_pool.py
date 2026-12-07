"""Small rotating pool from confirmed playback, never from 302 issuance."""
import time
from psycopg.types.json import Jsonb
from . import db,replicas,dynamic_mirrors


def record(c,viewer,item,version):
    if not version:return
    changed=c.execute("""INSERT INTO mirror_heat(viewer,item_id,media_source_id,last_seen) VALUES(%s,%s,%s,now())
      ON CONFLICT(viewer,item_id,media_source_id) DO UPDATE SET last_seen=now()
      WHERE mirror_heat.last_seen<now()-interval '15 minutes' RETURNING last_seen""",(viewer,item,version)).fetchone()
    if changed:c.execute("INSERT INTO settings(key,value) VALUES('hot_pool_next','0') ON CONFLICT(key) DO UPDATE SET value='0'")


def selected(cfg):
    with db.tx() as c:
        rows=c.execute("""SELECT r.*,h.viewers,h.last_seen FROM
          (SELECT item_id,media_source_id,count(*) AS viewers,max(last_seen) AS last_seen FROM mirror_heat
           WHERE last_seen>now()-%s*interval '1 day' GROUP BY item_id,media_source_id) h
          JOIN LATERAL (SELECT * FROM resources WHERE emby_item_id=h.item_id AND emby_source_id=h.media_source_id
           AND available AND retired_at IS NULL AND verified_at IS NOT NULL AND provider_hash<>'' AND connector_id IS NOT NULL AND size>0
           AND labels->>'owned_replica' IS DISTINCT FROM 'true' ORDER BY verified_at DESC LIMIT 1) r ON true
          ORDER BY h.viewers DESC,h.last_seen DESC,r.id LIMIT 200""",(int(cfg['hot_pool_window_days']),)).fetchall()
    chosen=[];total=0;budget=int(cfg['hot_pool_budget_gb'])*1024**3
    for r in rows:
        if len(chosen)>=int(cfg['hot_pool_limit']):break
        if total+r['size']>budget:continue
        chosen.append(r);total+=r['size']
    return chosen,total


def snapshot():
    cfg=replicas.policy();items,total=selected(cfg);ready=0
    with db.tx() as c:
        accounts=c.execute("SELECT count(*) AS n FROM connectors WHERE enabled AND kind='openlist' AND config->>'playback_enabled' IS DISTINCT FROM 'false' AND config->>'redirect_compatible'='true' AND health->>'ok' IS DISTINCT FROM 'false' AND (circuit_until IS NULL OR circuit_until<now())").fetchone()['n']
        for r in items:
            n=c.execute("SELECT count(DISTINCT r.connector_id) AS n FROM resources r JOIN connectors a ON a.id=r.connector_id WHERE a.enabled AND a.config->>'playback_enabled' IS DISTINCT FROM 'false' AND a.config->>'redirect_compatible'='true' AND a.health->>'ok' IS DISTINCT FROM 'false' AND (a.circuit_until IS NULL OR a.circuit_until<now()) AND r.emby_item_id=%s AND r.emby_source_id=%s AND r.available AND r.retired_at IS NULL AND r.verified_at IS NOT NULL AND (r.expires_at IS NULL OR r.expires_at>now())",(r['emby_item_id'],r['emby_source_id'])).fetchone()['n']
            ready+=n>=max(2,min(max(2,accounts),int(cfg['max_replicas'])))
        owned=c.execute("""SELECT count(*) AS n,coalesce(sum(r.size),0) AS bytes FROM resources r JOIN replica_tasks t
          ON t.id::text=r.labels->>'replica_task' WHERE r.retired_at IS NULL AND r.labels->>'owned_replica'='true'
          AND t.context->>'purpose' IN ('hot_pool','baseline')""").fetchone()
    return {'enabled':cfg['hot_pool_enabled'],'selected':len(items),'ready':ready,'selected_bytes':total,
            'owned_copies':owned['n'],'owned_bytes':int(owned['bytes']),'limit':cfg['hot_pool_limit'],'budget_gb':cfg['hot_pool_budget_gb'],
            'window_days':cfg['hot_pool_window_days'],'items':[{'id':str(r['id']),'path':r['path'],'viewers':r['viewers']} for r in items],
            'note':'仅真实播放回传计热度；按人数和近期观看轮换。热池副本滚动续期，离开热池后按剩余期限回收；不再补齐全库。'}


def one():
    cfg=replicas.policy()
    if not cfg['hot_pool_enabled']:return False
    from . import automation
    from .background_budget import busy
    if not automation.in_window() or busy():return False
    with db.tx() as c:
        if not c.execute('SELECT pg_try_advisory_xact_lock(67922140) AS ok').fetchone()['ok']:return False
        old=c.execute("SELECT value FROM settings WHERE key='hot_pool_next' FOR UPDATE").fetchone()
        if old and float(old['value'])>time.time():return False
        c.execute("INSERT INTO settings(key,value) VALUES('hot_pool_next',%s) ON CONFLICT(key) DO UPDATE SET value=excluded.value",(Jsonb(time.time()+60),))
        c.execute("DELETE FROM mirror_heat WHERE last_seen<now()-interval '30 days'")
    items,_=selected(cfg);accounts=[a for a in db.connectors('openlist') if a.get('health',{}).get('ok') is not False];by_id={a['id']:a for a in accounts}
    for r in items:
        # Pool-owned copies alone get a rolling lease. Explicit and cold copies
        # keep the original per-task expiry and are never silently prolonged.
        with db.tx() as c:
            c.execute("""UPDATE resources copy SET expires_at=greatest(copy.expires_at,now()+coalesce((t.context->>'retention_days')::int,1)*interval '1 day')
              FROM replica_tasks t WHERE t.id::text=copy.labels->>'replica_task' AND t.context->>'purpose'='hot_pool'
              AND t.state='completed' AND copy.available AND copy.retired_at IS NULL AND copy.expires_at>now()
              AND copy.emby_item_id=%s AND copy.emby_source_id=%s""",(r['emby_item_id'],r['emby_source_id']))
    with db.tx() as c:
        if c.execute("SELECT 1 FROM replica_tasks WHERE state NOT IN ('completed','failed','expired') AND (context->>'purpose'='hot_pool' OR lease_until>now()) LIMIT 1").fetchone():return True
        occupied=c.execute("""SELECT coalesce(sum(r.size),0) AS bytes FROM resources r JOIN replica_tasks t
          ON t.id::text=r.labels->>'replica_task' WHERE r.retired_at IS NULL AND r.labels->>'owned_replica'='true'
          AND t.context->>'purpose' IN ('hot_pool','baseline')""").fetchone()['bytes']
    for r in items:
        # Count retained old pool copies too, not just the new top-ranked set.
        # A change of popular titles cannot exceed the global extra-copy cap.
        if occupied+r['size']>int(cfg['hot_pool_budget_gb'])*1024**3:continue
        origin=by_id.get(r['connector_id'])
        if not origin:continue
        for target in dynamic_mirrors.targets(r|{'config':origin['config']},accounts,cfg):
            with db.tx() as c:
                failed=c.execute("SELECT 1 FROM replica_tasks WHERE source_id=%s AND target_id=%s AND state='failed' AND updated_at>now()-interval '1 day'",(r['id'],target['id'])).fetchone()
            if failed:continue
            from fastapi import HTTPException
            try:replicas.enqueue(r['id'],target['id'],int(cfg['hot_retention_days']),dynamic=True,purpose='hot_pool')
            except HTTPException:continue
            return True
    return True
