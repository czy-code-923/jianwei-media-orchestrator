"""Hot-reloadable task lanes; provider and ffprobe limits stay independent."""
import os
from pathlib import Path
from . import db,background_budget

PRESETS={'quiet':{'label':'节制','workflow_concurrency':1,'recognition_concurrency':1,'transfer_concurrency':1},
         'balanced':{'label':'均衡 · 推荐','workflow_concurrency':2,'recognition_concurrency':2,'transfer_concurrency':1},
         'fast':{'label':'批量整理','workflow_concurrency':4,'recognition_concurrency':2,'transfer_concurrency':2}}

def host():
    try:
        values={line.split(':',1)[0]:int(line.split()[1])*1024 for line in Path('/proc/meminfo').read_text().splitlines() if line.startswith(('MemTotal:','MemAvailable:'))}
        return {'cpu_threads':os.cpu_count() or 1,'memory_total_mib':values['MemTotal']//1048576,'memory_available_mib':values['MemAvailable']//1048576}
    except (OSError,ValueError,KeyError):return {'cpu_threads':1,'memory_total_mib':0,'memory_available_mib':0}

def limits(cfg):
    values={k:max(1,min(cap,int(cfg.get(k,1)))) for k,cap in [('workflow_concurrency',4),('recognition_concurrency',3),('transfer_concurrency',2)]}
    # Falling limits stop new admissions; in-flight operations finish safely.
    info=host()
    container_tight=False
    try:
        ceiling=Path('/sys/fs/cgroup/memory.max').read_text().strip()
        container_tight=ceiling!='max' and int(Path('/sys/fs/cgroup/memory.current').read_text())>int(ceiling)*.85
    except (OSError,ValueError):pass
    if background_budget.busy() or container_tight or info['memory_available_mib'] and info['memory_available_mib']<1024:return {k:1 for k in values}
    return values

def snapshot(cfg):
    info=host()
    recommendation='balanced' if info['cpu_threads']>=4 and info['memory_available_mib']>=2048 else 'quiet'
    activity=db.setting('queue_activity',{})
    import time
    effective=activity.get('effective',limits(cfg)) if time.time()-activity.get('at',0)<30 else limits(cfg)
    return {'host':info,'recommended':recommendation,'presets':PRESETS,'effective':effective,'activity':activity,'note':'任务、资料识别、分享转存分别排队。CPU/IO繁忙、可用内存不足1GiB或工作器达到85%内存上限时自动降档。账号间隔、每盘槽位、下载并发、空间水位及单路Emby后台探测独立生效；降档不打断进行中操作。'}
