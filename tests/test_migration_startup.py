from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from pathlib import Path
import threading

from orchestrator import db, workflow
from test_workflow import isolated, IDENT


def test_concurrent_starters_apply_schema_only_once(monkeypatch):
    original = db.tx
    schema = Path(db.__file__).with_name('schema.sql').read_text(encoding='utf-8')
    calls = []
    barrier = threading.Barrier(2)

    class Connection:
        def __init__(self, conn):
            self.conn = conn

        def execute(self, sql, *args, **kwargs):
            if sql == schema:
                calls.append(sql)
            return self.conn.execute(sql, *args, **kwargs)

    @contextmanager
    def observed():
        with original() as conn:
            yield Connection(conn)

    monkeypatch.setattr(db, 'tx', observed)

    def start():
        barrier.wait(timeout=5)
        db.migrate()

    with ThreadPoolExecutor(max_workers=2) as executor:
        futures = [executor.submit(start) for _ in range(2)]
        for future in futures:
            future.result(timeout=10)
    assert len(calls) == 1


def test_restart_does_not_wait_for_active_jobs_table():
    db.migrate()
    job = workflow.create_job('migration restart fixture', IDENT)
    with ThreadPoolExecutor(max_workers=1) as executor:
        with db.tx() as conn:
            conn.execute('UPDATE jobs SET progress=1 WHERE id=%s', (job['id'],))
            # A repeated ALTER would wait for this transaction. An unchanged
            # schema must start successfully while normal jobs remain active.
            executor.submit(db.migrate).result(timeout=3)


def test_changed_schema_is_applied_and_fingerprint_is_atomic(monkeypatch):
    import hashlib
    import pytest

    db.migrate()
    previous = db.setting('database_schema_hash')
    original = Path.read_text
    schema_path = Path(db.__file__).with_name('schema.sql')
    schema = schema_path.read_text(encoding='utf-8') + '\nSELECT 1;\n'
    monkeypatch.setattr(Path, 'read_text', lambda path, *a, **kw: schema if path == schema_path else original(path, *a, **kw))
    db.migrate()
    assert db.setting('database_schema_hash') == hashlib.sha256(schema.encode()).hexdigest() != previous
    current = db.setting('database_schema_hash')
    schema += '\nSELECT nonexistent_startup_function();\n'
    with pytest.raises(Exception, match='nonexistent_startup_function'):
        db.migrate()
    assert db.setting('database_schema_hash') == current
