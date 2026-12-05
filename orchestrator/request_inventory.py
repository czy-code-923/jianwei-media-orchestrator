"""Fulfil held requests from committed local import evidence, without cloud IO."""
import json
import time
from psycopg.types.json import Jsonb
from . import config,db,media,sync,workflow
from .security import digest,local_path

MAX_RESOURCES=2000

def cached_metadata(identity,imports):
    # Read at most three bounded SSD snapshots, never media.metadata(): that
    # accessor may supplement aliases or call a provider on a cache miss.
    variants=[identity]+[r['identity'] for r in imports[:2]]
    for variant in variants:
        path=config.ROOT/'metadata'/digest(media.asset_key(variant))/'metadata.json'
        try:
            path=local_path(path,[config.ROOT/'metadata'])
            if path.stat().st_size>4*1024*1024:continue
            data=json.loads(path.read_text(encoding='utf-8'))
            if not isinstance(data,dict):continue
            origin=data.get('_identity',{})
            if not isinstance(origin,dict):continue
            if any(str(origin.get(k,''))!=str(identity.get(k,'')) for k in ('source','media_id','media_type')):continue
            # Unknown/open-ended requests must not be completed using a stale
            # schedule. Ended series may reuse their committed SSD snapshot.
            if data.get('status') not in ('Ended','Canceled') and time.time()-path.stat().st_mtime>21600:continue
            return data
        except (OSError,ValueError,TypeError):continue
    return None

def expected(identity,imports):
    if identity['media_type']=='movie':return {None}
    season=int(identity.get('season') or 0)
    if identity.get('episode'):return {(season,int(identity['episode']))}
    start=int(identity.get('episode_start') or 0);end=int(identity.get('episode_end') or start)
    if season and start and end:return {(season,n) for n in range(start,end+1)}
    meta=cached_metadata(identity,imports)
    if not meta:return set()
    if not season and not meta.get('_seasons'):return set()
    if not season:meta={k:v for k,v in meta.items() if k!='_season'}
    if season:
        selected=meta.get('_season')
        if not selected or int(selected.get('season_number',-1))!=season:
            selected=next((s for s in meta.get('_seasons',[]) if int(s.get('season_number',-1))==season),None)
        if not selected:return set()
        meta={**meta,'_season':selected}
    numbers=media.expected_episodes(meta,identity)
    return {(season,n) if season else (n//100000,n%100000) for n in numbers}

def match(c,job):
    ident=job['identity']
    if ident.get('media_type') not in ('movie','tv') or job['policy'].get('upgrade'):return None
    args=(ident['source'],str(ident['media_id']),ident['media_type'])
    resources=c.execute("""SELECT r.id,r.identity,r.emby_item_id,r.size FROM resources r
      LEFT JOIN connectors a ON a.id=r.connector_id
      WHERE r.identity->>'source'=%s AND r.identity->>'media_id'=%s AND r.identity->>'media_type'=%s
      AND r.available AND r.missing_since IS NULL AND r.verified_at IS NOT NULL AND r.emby_item_id<>'' AND r.size>0
      AND r.retired_at IS NULL AND (r.expires_at IS NULL OR r.expires_at>now())
      AND (r.connector_id IS NULL OR (a.enabled AND a.config->>'deleted' IS DISTINCT FROM 'true'))
      ORDER BY r.verified_at DESC LIMIT %s""",(*args,MAX_RESOURCES+1)).fetchall()
    if not resources or len(resources)>MAX_RESOURCES:return None
    # A native ID alone can appear before artwork/import finishes. Require a
    # completed importing job that owns this exact resource ID, not just title.
    imports=c.execute("""SELECT r.id AS resource_id,j.identity,j.parent FROM resources r
      JOIN LATERAL (SELECT identity,context->>'emby_id' AS parent FROM jobs
        WHERE identity->>'source'=%s AND identity->>'media_id'=%s AND identity->>'media_type'=%s
        AND state='completed' AND context->>'emby_id'<>'' AND id<>%s
        AND context->'files' @> jsonb_build_array(jsonb_build_object('id',r.id::text))
        ORDER BY updated_at DESC LIMIT 1) j ON true WHERE r.id=ANY(%s)""",
      (*args,job['id'],[r['id'] for r in resources])).fetchall()
    try:needed=expected(ident,imports)
    except (ValueError,TypeError,AttributeError,KeyError):return None
    if not needed or len(needed)>MAX_RESOURCES:return None
    proofs={str(entry['resource_id']):entry['parent'] for entry in imports}
    covered={};parents=set()
    for resource in resources:
        parent=proofs.get(str(resource['id']))
        if not parent:continue
        rid=resource['identity']
        try:key=None if ident['media_type']=='movie' else (int(rid.get('season') or 0),int(rid.get('episode') or 0))
        except (ValueError,TypeError):continue
        if key not in needed or key in covered:continue
        # Movie import must point at this exact native version. Series parents
        # come from the already completed workflow's validated parent ID.
        if ident['media_type']=='movie' and parent!=resource['emby_item_id']:continue
        covered.setdefault(key,resource['id']);parents.add(parent)
    if not covered or len(parents)!=1:return None
    return {'expected':len(needed),'covered':len(covered),'complete':needed.issubset(covered),
            'emby_id':next(iter(parents)),'resource_ids':sorted(str(x) for x in covered.values())}

def one():
    policy=sync.dispatch_policy()
    if not policy['reconcile_enabled']:return False
    interval=max(60,min(3600,int(policy['reconcile_seconds'])))
    with db.tx() as c:
        # Bound the entire worker fleet to one local check per five seconds.
        if not c.execute("""INSERT INTO operation_leases(key,owner,expires_at)
          VALUES('request-inventory','local-only',now()+interval '5 seconds')
          ON CONFLICT(key) DO UPDATE SET expires_at=excluded.expires_at
          WHERE operation_leases.expires_at<=now() RETURNING key""").fetchone():return False
        job=c.execute("""SELECT j.* FROM jobs j WHERE state='blocked' AND context->>'dispatch_hold'='true'
          AND archived_at IS NULL AND NOT cancel_requested AND inventory_next_run<=now()
          AND (lease_until IS NULL OR lease_until<now())
          AND EXISTS(SELECT 1 FROM requests r WHERE r.job_id=j.id AND r.status IN ('accepted','downloading'))
          ORDER BY inventory_next_run,j.created_at FOR UPDATE SKIP LOCKED LIMIT 1""").fetchone()
        if not job:return False
        c.execute("UPDATE jobs SET inventory_next_run=now()+%s*interval '1 second' WHERE id=%s",(interval,job['id']))
        result=match(c,job)
        if not result:return True
        fingerprint=digest(json.dumps(result,sort_keys=True))
        if job['context'].get('inventory_fingerprint')==fingerprint:return True
        ctx=job['context']|{'inventory_fingerprint':fingerprint,'inventory_match':result}
        state='blocked';progress=min(95,result['covered']*100//result['expected'])
        note=f"本地已核实入库 {result['covered']}/{result['expected']}，继续等待补齐；未执行下载"
        if result['complete']:
            state='completed';progress=100;ctx.update(emby_id=result['emby_id'],completed_by='local_inventory')
            ctx.pop('dispatch_hold',None);ctx.pop('_resume_state',None)
            note='已按本地入库记录匹配完整资源，未执行下载；等待用户后台核实并同步完成'
        c.execute("UPDATE jobs SET state=%s,progress=%s,context=%s,last_error='',updated_at=now() WHERE id=%s",(state,progress,Jsonb(ctx),job['id']))
        workflow.emit(c,job|{'context':ctx},'completed' if result['complete'] else 'searching',progress,note)
        # Do not re-broadcast the already imported title or create copy/download
        # plans. Existing outbox CAS and native ProviderId validation stay final.
        db.audit('request_inventory',note,job['id'],{'matched':result['covered'],'expected':result['expected'],'cloud_requests':0},conn=c)
    return True
