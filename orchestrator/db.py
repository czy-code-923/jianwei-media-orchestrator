import json
import atexit
import threading
import os
import socket
import hashlib
from contextlib import contextmanager
from pathlib import Path
from psycopg.rows import dict_row
from psycopg.types.json import Jsonb
from psycopg_pool import ConnectionPool
from . import config

_pool = None
_lock = threading.Lock()

def close():
    global _pool
    with _lock:
        if _pool is not None:
            _pool.close()
            _pool = None

atexit.register(close)

def pool():
    global _pool
    with _lock:
        if _pool is None:
            _pool = ConnectionPool(config.DSN, min_size=1, max_size=max(4,min(32,int(os.environ.get('JW_DB_POOL_MAX','12')))), timeout=8,
                                   kwargs={'row_factory': dict_row}, open=True)
    return _pool

def owner_instance():
    try:started=Path('/proc/1/stat').read_text().rsplit(')',1)[1].split()[19]
    except (OSError,IndexError):started='unknown'
    return socket.gethostname()+':'+started


@contextmanager
def tx():
    with pool().connection() as conn:
        with conn.transaction():
            # A container incarnation, not a timeout, lets the host prove an
            # interrupted owner is gone before recovering its API/job leases.
            conn.execute("SELECT set_config('jianwei.owner',%s,true)",(owner_instance(),))
            yield conn

def migrate():
    schema = Path(__file__).with_name('schema.sql').read_text(encoding='utf-8')
    fingerprint = hashlib.sha256(schema.encode('utf-8')).hexdigest()
    with tx() as c:
        c.execute('SELECT pg_advisory_xact_lock(67922101)')
        # All three processes start independently. Replaying ALTER TABLE after
        # the first process has begun its work can deadlock with that work even
        # though migrations themselves hold an advisory lock. Commit the schema
        # and its fingerprint together; later starters then need no DDL locks.
        if c.execute("SELECT to_regclass('public.settings') AS name").fetchone()['name']:
            row = c.execute('SELECT value FROM settings WHERE key=%s', ('database_schema_hash',)).fetchone()
            if row and row['value'] == fingerprint:
                return
        c.execute(schema)
        c.execute('INSERT INTO settings(key,value) VALUES(%s,%s) ON CONFLICT(key) DO UPDATE SET value=excluded.value,updated_at=now()',
                  ('database_schema_hash', Jsonb(fingerprint)))

def setting(name, default=None):
    with tx() as c:
        row = c.execute('SELECT value FROM settings WHERE key=%s', (name,)).fetchone()
    return row['value'] if row else default

def save_setting(name, value):
    with tx() as c:
        c.execute('INSERT INTO settings(key,value) VALUES(%s,%s) ON CONFLICT(key) DO UPDATE SET value=excluded.value,updated_at=now()', (name, Jsonb(value)))

def audit(category, message, entity='', details=None, conn=None):
    args = (category, str(entity), message[:500], Jsonb(details or {}))
    if conn:
        conn.execute('INSERT INTO audit(category,entity,message,details) VALUES(%s,%s,%s,%s)', args)
    else:
        with tx() as c:
            c.execute('INSERT INTO audit(category,entity,message,details) VALUES(%s,%s,%s,%s)', args)

def system():
    value=config.DEFAULT_SYSTEM | setting('system', {})
    synced=setting('sync_limits',{})
    if 'user_active' in synced:value['user_active_quota']=synced['user_active']
    return value

def connectors(kind=None, enabled=True):
    with tx() as c:
        return c.execute("SELECT * FROM connectors WHERE config->>'deleted' IS DISTINCT FROM 'true' AND (%s::text IS NULL OR kind=%s) AND (NOT %s OR enabled) ORDER BY name", (kind, kind, enabled)).fetchall()
