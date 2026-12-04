"""Redacted, deduplicated waits are not operational failures."""
import time
from psycopg.types.json import Jsonb
from . import db
from .security import redacted_error,digest

def error(task,exc,entity='',conn=None):
    from .adapters import Deferred
    waiting=isinstance(exc,Deferred)
    category=('task_wait' if task=='task' else 'worker_wait') if waiting else ('task_error' if task=='task' else 'worker_error')
    message=redacted_error(exc)
    key='observation:'+digest(task+':'+str(entity)+':'+category)
    def save(c):
        c.execute('SELECT pg_advisory_xact_lock(hashtextextended(%s,56))',(key,))
        prior=c.execute('SELECT value FROM settings WHERE key=%s',(key,)).fetchone()
        old=prior['value'] if prior else {}
        if old.get('message')==message and time.time()-old.get('at',0)<(900 if waiting else 60):return
        db.audit(category,message,entity,{'task':task,'waiting':waiting,'exception':type(exc).__name__},conn=c)
        c.execute('INSERT INTO settings(key,value) VALUES(%s,%s) ON CONFLICT(key) DO UPDATE SET value=excluded.value,updated_at=now()', (key,Jsonb({'message':message,'at':int(time.time())})))
    if conn:save(conn)
    else:
        with db.tx() as c:save(c)
