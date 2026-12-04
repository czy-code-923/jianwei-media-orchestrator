"""Cheap host CPU samples: postpone optional work instead of starving requests."""
import os,time,threading
from pathlib import Path
_lock=threading.Lock();_last=None;_busy=False

def busy():
    global _last,_busy
    if os.environ.get('JW_TEST_MODE')=='disposable':return False
    try:
        with _lock:
            now=time.monotonic()
            if _last and now-_last[0]<2:return _busy
            fields=[int(x) for x in Path('/proc/stat').read_text().splitlines()[0].split()[1:9]]
            total=sum(fields);idle=fields[3]+fields[4]
            if _last and total>_last[1]:_busy=1-(idle-_last[2])/(total-_last[1])>.75
            else:_busy=os.getloadavg()[0]>max(1,os.cpu_count() or 1)*.75
            _last=(now,total,idle)
            return _busy
    except (OSError,ValueError,IndexError):return False
