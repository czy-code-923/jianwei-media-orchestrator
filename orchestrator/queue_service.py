"""Independent, bounded lanes so scans cannot starve queued media jobs."""
import threading,time
from concurrent.futures import ThreadPoolExecutor
from . import db,automation,queue_capacity

def report(key,error):
    # Error storage can fail in the same database outage that caused the task
    # failure. Observability must never terminate the dispatch/recovery loop.
    try:
        from .observability import error as record
        record(key,error)
    except Exception:
        print('queue_error',key,type(error).__name__,flush=True)

def business_activity():
    with db.tx() as c:
        return {key:c.execute('SELECT count(*) AS n FROM '+table+' WHERE lease_until>now()').fetchone()['n']
                for key,table in [('workflow_concurrency','jobs'),('recognition_concurrency','resource_automation'),('transfer_concurrency','feed_entries')]}

class Lanes:
    def __init__(self):
        self.pool=ThreadPoolExecutor(max_workers=9,thread_name_prefix='intake')
        self.running={}

    def tick(self,owner):
        from . import workflow,recognition,feeds
        cfg=automation.settings();self.capacity=queue_capacity.decision(cfg);limits=self.capacity['effective']
        self.effective=limits
        manual=db.system()['paused'] or not automation.in_window(cfg)
        actions={'workflow_concurrency':lambda:workflow.work_once(owner,manual_only=manual),
                 'recognition_concurrency':lambda:recognition.one(manual_only=manual),
                 'transfer_concurrency':lambda:feeds.transfer_one(manual_only=manual)}
        for name,old in list(self.running.items()):
            if not old.done():continue
            try:old.result()
            except Exception as error:
                report(name[0],error)
            del self.running[name]
        for key,fn in actions.items():
            for slot in range(limits[key]):
                name=(key,slot);old=self.running.get(name)
                if old and not old.done():continue
                self.running[name]=self.pool.submit(fn)
        return {key:sum(1 for (kind,_),f in self.running.items() if kind==key and not f.done()) for key in actions}

def start(owner):
    stop=threading.Event()
    def run():
        lanes=Lanes();last=0
        try:
            while not stop.is_set():
                try:
                    active=lanes.tick(owner)
                    if time.monotonic()-last>=10:
                        db.save_setting('queue_activity',{'at':int(time.time()),'running':business_activity(),'threads':active,**lanes.capacity});last=time.monotonic()
                except Exception as error:
                    report('queue-lanes',error)
                stop.wait(1)
        finally:lanes.pool.shutdown(wait=True)
    thread=threading.Thread(target=run,name='queue-dispatch',daemon=True);thread.start()
    return stop,thread
