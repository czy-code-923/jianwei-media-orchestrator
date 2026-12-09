"""Cross-process singleflight without keeping a DB connection during I/O."""
import time,uuid
from . import db
from .adapters import Deferred
from .security import unseal,seal

class LinkWait(Deferred):shared_wait=True

def cache_seconds(value,requested,now=None):
    """Never outlive a signed expiry; unknown formats stay at two minutes."""
    from urllib.parse import urlsplit,parse_qs
    now=time.time() if now is None else now
    ttl=min(600,max(5,int(requested)))
    if value.get('temporary_wait'):return 2
    if value.get('direct_denied') or value.get('object_missing'):return min(ttl,30)
    query=parse_qs(urlsplit(value.get('url','')).query);deadlines=[]
    for name in ('expires','Expires','expire','exp','e','t'):
        for raw in query.get(name,[]):
            try:
                stamp=float(raw);stamp=stamp/1000 if stamp>100000000000 else stamp
                if now-86400<stamp<now+31536000:deadlines.append(stamp)
            except (ValueError,OverflowError):pass
    return max(0,min(ttl,int(min(deadlines)-now-30))) if deadlines else min(ttl,120)

def cached(c,key):
    r=c.execute('SELECT ciphertext FROM link_cache WHERE cache_key=%s AND expires_at>now()',(key,)).fetchone()
    return unseal(r['ciphertext']) if r else None

def get(key,connector,version,ttl,build):
    owner=db.owner_instance()+':'+str(uuid.uuid4());operation='link:'+key;deadline=time.monotonic()+16
    while True:
        with db.tx() as c:
            value=cached(c,key)
            if value is not None:return value,True
            won=c.execute("INSERT INTO operation_leases VALUES(%s,%s,now()+interval '40 seconds') ON CONFLICT(key) DO UPDATE SET owner=excluded.owner,expires_at=excluded.expires_at WHERE operation_leases.expires_at<now() RETURNING owner",(operation,owner)).fetchone()
        if won:break
        if time.monotonic()>=deadline:raise LinkWait('同一播放地址正在解析，请重试；没有重复请求网盘',retry_after=2)
        from .play_deadline import remaining
        remaining();time.sleep(.08)
    try:
        # A waiter may read the cache before the prior owner commits, then win
        # its insert just after that owner publishes and releases the lease.
        # Recheck after ownership: otherwise the same link is resolved twice.
        with db.tx() as c:value=cached(c,key)
        if value is not None:return value,True
        value=build()
        with db.tx() as c:
            own=c.execute('SELECT 1 FROM operation_leases WHERE key=%s AND owner=%s AND expires_at>now() FOR UPDATE',(operation,owner)).fetchone()
            if not own:raise LinkWait('直链解析租约已过期，请重试',retry_after=2)
            seconds=cache_seconds(value,ttl)
            c.execute("INSERT INTO link_cache VALUES(%s,%s,%s,now()+%s*interval '1 second',%s) ON CONFLICT(cache_key) DO UPDATE SET ciphertext=excluded.ciphertext,expires_at=excluded.expires_at,mapping_version=excluded.mapping_version",(key,connector,seal(value),seconds,version))
        return value,False
    finally:
        with db.tx() as c:c.execute('DELETE FROM operation_leases WHERE key=%s AND owner=%s',(operation,owner))
