"""Persistent per-account page budgets; no force-refresh and no catch-up bursts."""
import time,uuid
from contextvars import ContextVar
from contextlib import contextmanager
from psycopg.types.json import Jsonb
from . import db,automation

page_active=ContextVar('bounded_directory_page',default=False)


def page_wait(config):return min(15,max(4,int(config.get('interval_seconds',5))+1))


@contextmanager
def page_turn(account):
    # One page per existing account budget, not a second API concurrency slot.
    # Give that admitted page a short fair turn amongst bulk/manual tasks;
    # actual playback and native pressure-copy requests still take precedence.
    lease=uuid.uuid4();token=page_active.set(True)
    try:
        with db.tx() as c:c.execute("INSERT INTO account_leases(id,connector_id,scope,expires_at) VALUES(%s,%s,'scan-priority',now()+%s*interval '1 second')",(lease,account['id'],max(8,page_wait(account['config'])+2)))
        yield
    finally:
        page_active.reset(token)
        with db.tx() as c:c.execute('DELETE FROM account_leases WHERE id=%s',(lease,))

def claim():
    from .background_budget import busy
    if busy():return None
    cfg=automation.settings()
    if not cfg['scan_enabled']:return None
    if not automation.in_window(cfg):return None
    rows=db.connectors('openlist');parents={r['config'].get('driver') for r in rows}
    accounts=[r for r in rows if not r['config'].get('playback_helper_for') and not (r['config'].get('driver') in ('UCTV','QuarkTV') and {'UCTV':'UC','QuarkTV':'Quark'}[r['config']['driver']] in parents)]
    if not accounts:return None
    by_id={r['id']:r for r in accounts};now=int(time.time())
    with db.tx() as c:
        c.execute('SELECT pg_advisory_xact_lock(67922156)')
        for row in accounts:
            c.execute('INSERT INTO index_cursors(connector_id,path) VALUES(%s,%s) ON CONFLICT DO NOTHING',(row['id'],row['config'].get('root','/')))
        candidates=c.execute('SELECT * FROM index_cursors WHERE connector_id=ANY(%s) AND next_run<=now() AND (lease_until IS NULL OR lease_until<now()) ORDER BY (page>1) DESC,next_run,connector_id,path FOR UPDATE SKIP LOCKED', (list(by_id),)).fetchall()
        gates=c.execute("SELECT value FROM settings WHERE key='scan_account_budget'").fetchone()
        gates=dict(gates['value']) if gates else {}
        for cursor in candidates:
            if '/见微副本/' in cursor['path'] or cursor['path'].endswith('/见微副本'):continue
            key=str(cursor['connector_id']);gate=gates.get(key,{})
            if now-int(gate.get('window',0))>=3600:gate={'window':now,'pages':0,'next':0}
            if gate.get('next',0)>now or gate['pages']>=cfg['scan_pages_per_hour']:continue
            account=by_id[cursor['connector_id']]
            if account.get('circuit_until') and account['circuit_until'].timestamp()>time.time():continue
            # Admission failures do not discover a page. Avoid spending the
            # entire hourly scan budget on requests known to be blocked before
            # I/O. The account_slot lock still rechecks races before sending.
            blocked=c.execute("""SELECT
              EXISTS(SELECT 1 FROM account_waiters WHERE connector_id=%s AND expires_at>now()) OR
              EXISTS(SELECT 1 FROM playback_demands WHERE connector_id=%s AND expires_at>now()) OR
              EXISTS(SELECT 1 FROM account_leases WHERE connector_id=%s AND expires_at>now() AND scope IN ('link','mirror-priority')) AS blocked""",(account['id'],)*3).fetchone()['blocked']
            if blocked:continue
            gate.update(pages=gate['pages']+1,next=now+cfg['scan_spacing_seconds']);gates[key]=gate
            c.execute("INSERT INTO settings(key,value) VALUES('scan_account_budget',%s) ON CONFLICT(key) DO UPDATE SET value=excluded.value,updated_at=now()",(Jsonb(gates),))
            # Crash recovery retries after this lease; account budgets survive restarts.
            c.execute("UPDATE index_cursors SET lease_until=now()+interval '5 minutes' WHERE connector_id=%s AND path=%s",(cursor['connector_id'],cursor['path']))
            return by_id[cursor['connector_id']],cursor
    return None
