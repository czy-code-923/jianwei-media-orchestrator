"""Cross-process singleflight without keeping a DB connection during I/O."""
import time,uuid
from . import db
from .adapters import Deferred
from .security import unseal,seal

class LinkWait(Deferred):shared_wait=True

def cached(c,key):
    r=c.execute('SELECT ciphertext FROM link_cache WHERE cache_key=%s AND expires_at>now()',(key,)).fetchone()
    return unseal(r['ciphertext']) if r else None

def get(key,connector,version,ttl,build):
    owner=str(uuid.uuid4());operation='link:'+key;deadline=time.monotonic()+16
    while True:
        with db.tx() as c:
            value=cached(c,key)
            if value is not None:return value,True
            won=c.execute("INSERT INTO operation_leases VALUES(%s,%s,now()+interval '40 seconds') ON CONFLICT(key) DO UPDATE SET owner=excluded.owner,expires_at=excluded.expires_at WHERE operation_leases.expires_at<now() RETURNING owner",(operation,owner)).fetchone()
        if won:break
        if time.monotonic()>=deadline:raise LinkWait('同一播放地址正在解析，请重试；没有重复请求网盘',retry_after=2)
        time.sleep(.08)
    try:
        value=build()
        with db.tx() as c:
            own=c.execute('SELECT 1 FROM operation_leases WHERE key=%s AND owner=%s AND expires_at>now() FOR UPDATE',(operation,owner)).fetchone()
            if not own:raise LinkWait('直链解析租约已过期，请重试',retry_after=2)
            c.execute("INSERT INTO link_cache VALUES(%s,%s,%s,now()+%s*interval '1 second',%s) ON CONFLICT(cache_key) DO UPDATE SET ciphertext=excluded.ciphertext,expires_at=excluded.expires_at,mapping_version=excluded.mapping_version",(key,connector,seal(value),ttl,version))
        return value,False
    finally:
        with db.tx() as c:c.execute('DELETE FROM operation_leases WHERE key=%s AND owner=%s',(operation,owner))
