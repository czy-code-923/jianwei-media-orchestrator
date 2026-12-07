import threading
from concurrent.futures import ThreadPoolExecutor
from orchestrator import db, mirror_service, replicas, dynamic_mirrors, background_budget, observability
from test_workflow import isolated


def test_copy_advances_while_general_worker_is_blocked_and_pause_is_respected(monkeypatch):
    entered=threading.Event();release=threading.Event();copied=threading.Event();stop=threading.Event()
    monkeypatch.setattr(background_budget,'busy',lambda:False)
    monkeypatch.setattr(dynamic_mirrors,'one',lambda:None)
    monkeypatch.setattr(replicas,'one',lambda:copied.set())
    paused={'paused':True};monkeypatch.setattr(db,'system',lambda:paused)
    mirror_service.tick();assert not copied.is_set()
    paused['paused']=False
    def blocked_scan():
        entered.set();release.wait(5)
    with ThreadPoolExecutor(1) as pool:
        pending=pool.submit(blocked_scan);assert entered.wait(1)
        thread=threading.Thread(target=mirror_service.serve,args=(stop,));thread.start()
        try:
            assert copied.wait(1)
            assert not pending.done()
        finally:
            stop.set();thread.join(2);release.set()
    assert not thread.is_alive()


def test_pressure_planner_failure_does_not_starve_existing_copy_and_busy_host_defers(monkeypatch):
    calls=[]
    monkeypatch.setattr(db,'system',lambda:{'paused':False})
    monkeypatch.setattr(background_budget,'busy',lambda:True)
    monkeypatch.setattr(replicas,'one',lambda:calls.append('copy'))
    def broken():raise RuntimeError('isolated planning failure')
    monkeypatch.setattr(dynamic_mirrors,'one',broken)
    monkeypatch.setattr(observability,'error',lambda label,error:calls.append(label))
    mirror_service.tick();assert calls==[]
    monkeypatch.setattr(background_budget,'busy',lambda:False)
    mirror_service.tick();assert calls==['dynamic-mirror-demand','copy']
