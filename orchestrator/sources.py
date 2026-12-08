"""Download eligibility is separate from search credentials and cloud storage."""
import time,uuid
from fastapi import HTTPException
from . import db,media
from .adapters import adapter,UpstreamError,Deferred
from .security import digest,redacted_error

KINDS={'mteam','torznab','rss','dianying'}

def normalize(policy):
    p=dict(policy)
    p['source_mode']=p.get('source_mode') or ('only' if p.get('site_ids') else 'auto')
    if p['source_mode'] not in ('auto','prefer','only'):raise HTTPException(400,'下载来源模式无效')
    try:p['site_ids']=list(dict.fromkeys(str(uuid.UUID(str(x))) for x in p.get('site_ids',[])))
    except (ValueError,TypeError):raise HTTPException(400,'请选择有效的下载来源')
    if len(p['site_ids'])>100 or p['source_mode']!='auto' and not p['site_ids']:raise HTTPException(400,'指定或优先来源时请选择至少一个站点 / RSS')
    return p

def reason(row):
    cfg=row['config']
    if not row.get('enabled') or cfg.get('deleted') or cfg.get('deleting'):return '连接已停用'
    if not cfg.get('download_enabled',True):return cfg.get('download_reason') or '管理员已暂停下载，检索可继续'
    if float(cfg.get('download_paused_until',0) or 0)>time.time():return '下载暂停期限尚未结束'
    if cfg.get('ratio_current') is not None and float(cfg.get('ratio_floor',0) or 0)>float(cfg['ratio_current']):return '手工登记的分享率低于本站下载下限'
    if row.get('circuit_until') and row['circuit_until'].timestamp()>time.time():return '站点正在退避 / 熔断'
    return ''

def catalog():
    return {str(x['id']):x for x in db.connectors(enabled=False) if x['kind'] in KINDS}

def eligible(row,policy,rows):
    if not row or reason(row):return False
    parent=row['config'].get('download_site_id')
    if parent and (parent not in rows or reason(rows[parent])):return False
    allowed=policy.get('site_ids',[])
    return policy.get('source_mode','only' if allowed else 'auto')!='only' or str(row['id']) in allowed or parent in allowed

def fingerprint(candidate):return digest(str(candidate['source'])+'\0'+str(candidate['id']))

def acquired_collections(identity):
    """Reuse a successfully acquired pack across episodes, without a site visit."""
    with db.tx() as c:
        rows=c.execute("""SELECT j.context->'candidate' AS candidate FROM jobs j
          JOIN feeds f ON f.id::text=j.context->>'dian_feed_id'
          WHERE j.identity->>'source'=%s AND j.identity->>'media_id'=%s
          AND j.identity->>'media_type'=%s AND j.identity->>'season'=%s
          AND f.config->>'deleted' IS DISTINCT FROM 'true'
          AND j.context->'candidate'->>'kind'='cloud_share'
          ORDER BY j.updated_at DESC LIMIT 100""",(identity.get('source'),str(identity.get('media_id')),identity.get('media_type'),str(identity.get('season',0)))).fetchall()
    return [r['candidate']|{'dian_unlocked':True} for r in rows if media.release_scope(r['candidate'].get('title','')).get('pack')]

def rank(candidates,policy,rows,rejected=()):
    selected=[];seen=set();preferred=policy.get('site_ids',[]);desired=policy.get('quality','2160p')
    for x in candidates:
        row=rows.get(str(x.get('source')));key=fingerprint(x)
        if key in seen or key in rejected or not eligible(row,policy,rows):continue
        from . import pt_accounting
        billing=pt_accounting.billing_source(row,rows)
        if not policy.get('_include_metered') and pt_accounting.blocked_reason(billing,x):continue
        size=int(x.get('size',0));seeders=int(x.get('seeders',0))
        cloud_slice=bool(policy.get('_cloud_episode') and x.get('kind')=='cloud_share' and media.release_scope(x['title']).get('pack'))
        if size<0 or not size and not x.get('rss') or (size>float(policy.get('max_size_gb',1000))*1024**3 and not cloud_slice) or seeders<=0:continue
        if policy.get('upgrade') and policy.get('upgrade_quality') and media.resolution_rank(media.quality(x['title'])['resolution'])<media.resolution_rank(desired):continue
        seen.add(key);selected.append(dict(x))
    def key(x):
        row=rows[x['source']];cfg=row['config'];source=cfg.get('download_site_id') or x['source']
        prefer=int(source in preferred or x['source'] in preferred)
        quality=media.quality(x['title'])['resolution']
        unlocked_pack=bool(x.get('kind')=='cloud_share' and x.get('dian_unlocked') and media.release_scope(x['title']).get('pack'))
        unlocked=bool(x.get('kind')=='cloud_share' and x.get('dian_unlocked'))
        return ((prefer if policy.get('source_mode')=='prefer' else 0),quality==desired,unlocked_pack,unlocked,media.resolution_rank(quality),int(cfg.get('download_priority',50)),int(x['seeders']),-int(x['size']),fingerprint(x))
    return sorted(selected,key=key,reverse=True)

def query(row,identity,title,policy,force=False):
    from .security import seal,unseal
    from .automation import settings
    cfg=settings();rss=row['kind']=='rss'
    interval=int(policy.get('rss_interval_seconds',cfg['rss_seconds']) if rss else policy.get('api_interval_seconds',cfg['api_seconds']))
    interval=max(600 if rss else 3600,min(604800,interval))
    if row['kind']=='dianying':interval=max(900,min(86400,int(row['config'].get('poll_seconds',1800))))
    scope=(str(identity.get('media_type'))+':'+str(identity.get('media_id'))+':'+str(identity.get('season',0))) if row['kind']=='dianying' else title
    key=digest('source-poll:'+str(row['id'])+':'+('rss' if rss else scope))
    with db.tx() as c:
        c.execute('SELECT pg_advisory_xact_lock(hashtextextended(%s,52))',(key,))
        cached=c.execute('SELECT value FROM source_search_cache WHERE key=%s AND expires_at>now()',(key,)).fetchone()
        if cached and (not force or rss):return unseal(cached['value'])
        items=adapter(row).search(identity,title)
        c.execute("INSERT INTO source_search_cache(key,value,expires_at) VALUES(%s,%s,now()+%s*interval '1 second') ON CONFLICT(key) DO UPDATE SET value=excluded.value,expires_at=excluded.expires_at",(key,seal(items),interval))
        return items

def collect(identity,title,titles,policy,selected=None,rejected=(),force_api=False):
    from . import rss_rules
    # A cloud collection's advertised total is not the size of the one episode
    # we transfer. The per-file limit is still enforced by the share worker.
    policy=dict(policy,_cloud_episode=bool(identity.get('episode')))
    rows=catalog()
    if selected:
        # Explicit candidate pins a release; account bans and pause rules still apply.
        scoped=dict(policy,source_mode='only',site_ids=[selected['source']])
        return rank([selected] if media.matches(selected,identity,titles) else [],scoped,rows,rejected)
    cached=[x for x in [*acquired_collections(identity),*rss_rules.candidates(identity)] if media.matches(x,identity,titles)]
    single_auto=bool(identity.get('episode') and not force_api)
    candidates=rank([x for x in cached if not single_auto or x.get('kind')=='cloud_share' or not media.release_scope(x['title']).get('pack')],policy,rows,rejected)
    # A suitable already-fetched release avoids extra PT search requests. If it
    # fails or misses requested quality, search all allowed APIs with rate limits.
    if not force_api and candidates and media.quality(candidates[0]['title'])['resolution']==policy.get('quality','2160p'):
        preferred=policy.get('site_ids',[])
        winner=rows[candidates[0]['source']]
        if policy.get('source_mode')!='prefer' or candidates[0]['source'] in preferred or winner['config'].get('download_site_id') in preferred:return candidates
    for row in rows.values():
        if not eligible(row,policy,rows) or row['config'].get('subscription_only'):continue
        try:candidates.extend(x for x in query(row,identity,title,policy,force_api) if media.matches(x,identity,titles))
        except Deferred:continue
        except UpstreamError as e:db.audit('source_error',redacted_error(e),row['id'])
    return rank([x for x in candidates if not single_auto or x.get('kind')=='cloud_share' or not media.release_scope(x['title']).get('pack')],policy,rows,rejected)
