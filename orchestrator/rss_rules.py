"""Broad feeds are discovery input; only explicit local allowlists can execute."""
import json
from . import db,config,media
from .security import digest

def rules(cfg):
    result=list(cfg.get('rules') or [])
    if cfg.get('identity') and not result:result=[{'identity':cfg['identity'],'title':cfg.get('identity_title','')}]
    return result

def prepare(cfg):
    items=rules(cfg)
    if len(items)>50:raise ValueError('每条RSS最多指定50部作品')
    clean=[];seen=set()
    for item in items:
        identity=dict(item.get('identity') or {})
        if not media.valid_identity(identity):raise ValueError('RSS规则需要有效资料身份')
        for key in ('episode_start','episode_end'):
            if identity.get(key) and not 1<=int(identity[key])<=10000:raise ValueError('RSS季集范围无效')
        if identity.get('episode_end') and int(identity['episode_end'])<int(identity.get('episode_start') or 1):raise ValueError('结束集不能小于开始集')
        meta=media.metadata(identity,item.get('title') or str(identity['media_id']))
        title=meta['_title'];aliases=list(dict.fromkeys([title,item.get('title',''),meta.get('original_title',''),meta.get('original_name',''),*meta.get('_aliases',[])]))
        key=media.asset_key(identity)
        if key in seen:continue
        seen.add(key);clean.append({'title':title,'identity':identity,'aliases':[x for x in aliases if x]})
    result=dict(cfg);result.pop('identity',None);result.pop('identity_title',None)
    result['rules']=clean;result['local_filter']='allowlist'
    return result

def match(feed,title):
    configured=rules(feed['config'])
    if not configured:
        with db.tx() as c:configured=[{'title':s['title'],'identity':s['identity']} for s in c.execute('SELECT title,identity FROM subscriptions WHERE enabled LIMIT 200').fetchall()]
    matched=[];ep=media.episode_number(title)
    for rule in configured:
        identity=dict(rule['identity']);aliases=rule.get('aliases',[])+[rule.get('title','')]
        cache=config.ROOT/'metadata'/digest(media.asset_key(identity))/'metadata.json'
        if cache.is_file():
            data=json.loads(cache.read_text(encoding='utf-8'));aliases+=[data.get('_title',''),*data.get('_aliases',[])]
        if not media.matches({'title':title},identity,aliases):continue
        if identity.get('media_type')=='tv':
            if not ep:continue  # Pack coverage cannot be inferred from a broad title.
            if identity.get('season') and int(identity['season'])!=ep[0]:continue
            if not int(identity.get('episode_start') or 1)<=ep[1]<=int(identity.get('episode_end') or 10000):continue
            for key in ('episode','episode_start','episode_end'):identity.pop(key,None)
            identity|={'season':ep[0],'episode':ep[1]}
        matched.append(identity)
    unique={media.asset_key(x):x for x in matched}
    return next(iter(unique.values())) if len(unique)==1 else {}

def same_identity(a,b):return media.asset_key(a)==media.asset_key(b)

def candidates(identity):
    """Use already fetched RSS before spending PT search calls."""
    with db.tx() as c:
        rows=c.execute("SELECT e.*,f.config FROM feed_entries e JOIN feeds f ON f.id=e.feed_id WHERE f.kind='rss' AND f.enabled AND e.state<>'filtered' AND e.identity->>'source'=%s AND e.identity->>'media_id'=%s ORDER BY e.created_at DESC LIMIT 300",(identity['source'],str(identity['media_id']))).fetchall()
    result=[]
    for row in rows:
        if not same_identity(row['identity'],identity) and not (identity.get('media_type')=='tv' and media.release_scope(row['title']).get('pack')):continue
        result.append({'id':row['fingerprint'],'title':row['title'],'source':str(row['feed_id']),'url_secret':row['secret'],'size':row['size'],'seeders':1,'rss':True})
    return result
