"""Only explicit, bounded import probes may follow a private STRM source."""
import uuid
from contextvars import ContextVar
from contextlib import contextmanager
from fastapi import HTTPException
from . import db
from .adapters import Deferred

active=ContextVar('controlled_probe_resolution',default=False)

@contextmanager
def resolving(resource):
    require_permission(resource)
    token=active.set(True)
    try:yield
    finally:active.reset(token)

@contextmanager
def permission(item_id):
    key='probe:'+str(item_id);owner=str(uuid.uuid4())
    with db.tx() as c:
        # One background ffprobe per Emby host, across API and worker processes.
        # Per-item exclusion alone permits concurrent probes to exhaust Emby's
        # memory even though the VPS itself has ample headroom.
        slot=c.execute("INSERT INTO operation_leases(key,owner,expires_at) VALUES('probe:global',%s,now()+interval '2 minutes') ON CONFLICT(key) DO UPDATE SET owner=excluded.owner,expires_at=excluded.expires_at WHERE operation_leases.expires_at<now() RETURNING owner",(owner,)).fetchone()
        if not slot:raise Deferred('已有后台媒体探测在执行，排队等待，优先保障播放',retry_after=30)
        row=c.execute("INSERT INTO operation_leases(key,owner,expires_at) VALUES(%s,%s,now()+interval '2 minutes') ON CONFLICT(key) DO UPDATE SET owner=excluded.owner,expires_at=excluded.expires_at WHERE operation_leases.expires_at<now() RETURNING owner",(key,owner)).fetchone()
        if not row:raise Deferred('同一媒体正在探测，稍后重试',retry_after=30)
    try:yield
    finally:
        with db.tx() as c:
            c.execute('DELETE FROM account_leases WHERE scope=%s',(key,))
            c.execute('DELETE FROM operation_leases WHERE key=%s AND owner=%s',(key,owner))
            c.execute("DELETE FROM operation_leases WHERE key='probe:global' AND owner=%s",(owner,))

def require_permission(resource):
    scope='probe:'+resource['emby_item_id'];cid=resource['connector_id']
    with db.tx() as c:
        if not c.execute('SELECT 1 FROM operation_leases WHERE key=%s AND expires_at>now()',(scope,)).fetchone():raise HTTPException(429,'自动回源探测已阻止，请通过媒体管家执行受控资料探测',headers={'Retry-After':'30'})
        row=c.execute('SELECT config,enabled FROM connectors WHERE id=%s FOR UPDATE',(cid,)).fetchone()
        if not row or not row['enabled']:raise HTTPException(503,'探测账号不可用')
        if c.execute('SELECT 1 FROM playback_demands WHERE connector_id=%s AND expires_at>now()',(cid,)).fetchone():raise HTTPException(429,'前台请求优先，资料探测稍后重试',headers={'Retry-After':'10'})
        if c.execute('SELECT 1 FROM account_leases WHERE connector_id=%s AND scope=%s AND expires_at>now()',(cid,scope)).fetchone():return
        cfg=row['config'];capacity=max(1,int(cfg.get('play_max_concurrent',2))-int(cfg.get('play_reserved_slots',0)))
        used=c.execute("SELECT (SELECT count(*) FROM playback_leases WHERE connector_id=%s AND expires_at>now())+(SELECT count(*) FROM account_leases WHERE connector_id=%s AND (scope='download' OR scope LIKE 'probe:%%') AND expires_at>now()) AS n",(cid,cid)).fetchone()['n']
        if used>=capacity:raise HTTPException(429,'前台播放优先，媒体信息探测等待空闲槽位',headers={'Retry-After':'30'})
        c.execute("INSERT INTO account_leases(id,connector_id,scope,expires_at) VALUES(%s,%s,%s,now()+interval '2 minutes')",(uuid.uuid4(),cid,scope))
