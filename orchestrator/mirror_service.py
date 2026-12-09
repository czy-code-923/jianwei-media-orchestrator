"""Advance playback spillover without waiting behind scans or subscription I/O."""
import threading
from . import db


def tick():
    from . import background_budget, dynamic_mirrors, replicas, observability,mirror_directories
    if db.system()['paused'] or background_budget.busy():
        return
    # Demand planning only reads local pressure/mappings. The copy worker still
    # owns its durable lease, account pacing, backoff and verification receipts.
    for name, action in (('dynamic-mirror-demand', dynamic_mirrors.one), ('replica', replicas.one),('mirror-empty-directories',mirror_directories.one)):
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
