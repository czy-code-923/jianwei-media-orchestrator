"""Bound playback resolution inside the outer authenticated gateway timeout."""
import time
from contextvars import ContextVar
from contextlib import contextmanager
import httpx
from .adapters import Deferred

_end=ContextVar('play_resolution_deadline',default=None)

class SlowResolution(Deferred):
    def __init__(self):super().__init__('网盘签发暂慢，已停止本轮等待；稍后重试或切换健康等价副本',retry_after=2)

def remaining():
    end=_end.get()
    if end is None:return None
    left=end-time.monotonic()
    if left<.15:raise SlowResolution()
    return left

def timeout():
    left=remaining()
    return httpx.Timeout(min(12,left),connect=min(4,left),write=min(4,left),pool=min(1,left)) if left is not None else None

@contextmanager
def budget(seconds=19):
    prior=_end.get();token=_end.set(min(prior,time.monotonic()+seconds) if prior else time.monotonic()+seconds)
    try:yield
    finally:_end.reset(token)
