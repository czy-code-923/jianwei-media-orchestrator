"""One account pool, foreground demand and cooperative background yielding."""
import uuid
from . import db

def limits(cfg):
    total=max(1,int(cfg.get('play_max_concurrent',2))-int(cfg.get('play_reserved_slots',0)))
    return total,min(total,max(1,int(cfg.get('playback_limit',total)))),min(total,max(1,int(cfg.get('background_limit',1))))


def probe_limit(cfg):return min(limits(cfg)[2],max(0,int(cfg.get('probe_limit',1))))

def usage(c,cid):
    return c.execute("SELECT (SELECT count(*) FROM playback_leases WHERE connector_id=%s AND expires_at>now()) AS playing,(SELECT count(*) FROM account_leases WHERE connector_id=%s AND (scope='download' OR scope LIKE 'probe:%%') AND expires_at>now()) AS background,(SELECT count(*) FROM account_leases WHERE connector_id=%s AND scope LIKE 'probe:%%' AND expires_at>now()) AS probes,EXISTS(SELECT 1 FROM playback_demands WHERE connector_id=%s AND expires_at>now()) AS demand",(cid,cid,cid,cid)).fetchone()

def demand_id(cid,viewer,item):return uuid.uuid5(uuid.NAMESPACE_URL,'jianwei-play:'+str(cid)+':'+viewer+':'+item)

def demand(c,cid,viewer,item):
    key=demand_id(cid,viewer,item)
    c.execute("INSERT INTO playback_demands VALUES(%s,%s,now()+interval '8 seconds') ON CONFLICT(id) DO UPDATE SET expires_at=excluded.expires_at",(key,cid))

def clear(c,cid,viewer,item):c.execute('DELETE FROM playback_demands WHERE id=%s',(demand_id(cid,viewer,item),))

def background_allowed(cfg,used,own=False):
    total,_,limit=limits(cfg);background=used['background']-(1 if own else 0)
    if used['demand'] or used['playing']+background>=total or background>=limit:return False
    spare=max(0,int(cfg.get('background_reserved_slots',1))) if used['playing'] else 0
    return used['playing']+background<max(0,total-spare)
