"""Advance playback spillover without waiting behind scans or subscription I/O."""
import threading
from . import db


def tick():
    from . import background_budget, dynamic_mirrors, replicas, observability,mirror_directories
    if db.system()['paused']:return
    saturated=background_budget.busy()
    if saturated:
        from .mirror_runtime import PRIORITY_SQL
        with db.tx() as c:
            current=c.execute("SELECT EXISTS(SELECT 1 FROM mirror_demands WHERE reason='playback_overflow' AND next_run<=now() AND expires_at>now()+interval '510 seconds') OR EXISTS(SELECT 1 FROM replica_tasks WHERE state NOT IN ('completed','failed','expired') AND next_run<=now() AND "+PRIORITY_SQL+") AS urgent").fetchone()['urgent']
        if not current:return
    # Demand planning only reads local pressure/mappings. The copy worker still
    # owns its durable lease, account pacing, backoff and verification receipts.
    actions=[('dynamic-mirror-demand', dynamic_mirrors.one), ('replica', replicas.one)]
    if not saturated:actions.append(('mirror-empty-directories',mirror_directories.one))
    for name, action in actions:
        try:
            action()
        except Exception as error:
            observability.error(name, error)


def serve(stop):
    while not stop.is_set():
        try:
            tick()
        except Exception as error:
            from . import observability
            observability.error('mirror-service', error)
        stop.wait(1)


def start():
    stop = threading.Event()
    thread = threading.Thread(target=serve, args=(stop,), name='native-copy', daemon=True)
    thread.start()
    return stop, thread
