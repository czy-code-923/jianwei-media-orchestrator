"""Hot-reloadable task lanes; provider and ffprobe limits stay independent."""
import os
from pathlib import Path
from . import db,background_budget

PRESETS={'quiet':{'label':'节制','workflow_concurrency':1,'recognition_concurrency':1,'transfer_concurrency':1},
         'balanced':{'label':'均衡 · 推荐','workflow_concurrency':2,'recognition_concurrency':2,'transfer_concurrency':1},
         'fast':{'label':'批量整理','workflow_concurrency':4,'recognition_concurrency':2,'transfer_concurrency':2}}
CGROUP=Path('/sys/fs/cgroup')

def host():
    try:
        values={line.split(':',1)[0]:int(line.split()[1])*1024 for line in Path('/proc/meminfo').read_text().splitlines() if line.startswith(('MemTotal:','MemAvailable:'))}
        return {'cpu_threads':os.cpu_count() or 1,'memory_total_mib':values['MemTotal']//1048576,'memory_available_mib':values['MemAvailable']//1048576}
    except (OSError,ValueError,KeyError):return {'cpu_threads':1,'memory_total_mib':0,'memory_available_mib':0}

def configured(cfg):
    return {k:max(1,min(cap,int(cfg.get(k,1)))) for k,cap in [('workflow_concurrency',4),('recognition_concurrency',3),('transfer_concurrency',2)]}

def worker_memory():
    result={}
    try:
        ceiling=(CGROUP/'memory.max').read_text().strip()
        current=int((CGROUP/'memory.current').read_text())
        stats={k:int(v) for k,v in (line.split() for line in (CGROUP/'memory.stat').read_text().splitlines())}
        # Linux charges page cache to the reader's cgroup. Inactive pages and
        # reclaimable inode/dentry slabs are not an exhausted Python heap.
        reclaimable=min(current,max(0,stats.get('inactive_file',0))+max(0,stats.get('slab_reclaimable',0)))
        result={'current_bytes':current,'limit_bytes':int(ceiling) if ceiling!='max' else None,
                'reclaimable_bytes':reclaimable,'working_set_bytes':current-reclaimable,'anonymous_bytes':stats.get('anon',0)}
    except (OSError,ValueError):pass
    try:
        full=next(line for line in (CGROUP/'memory.pressure').read_text().splitlines() if line.startswith('full '))
        result['stall_avg10']=float(dict(x.split('=',1) for x in full.split()[1:])['avg10'])
    except (OSError,ValueError,KeyError,StopIteration):pass
    return result

def decision(cfg):
    values=configured(cfg);info=host();memory=worker_memory();reasons=[]
    if background_budget.busy():reasons.append('主机CPU或磁盘IO繁忙')
    if info.get('memory_available_mib') and info['memory_available_mib']<1024:reasons.append('主机可用内存不足1GiB')
    if memory.get('limit_bytes') and memory['working_set_bytes']>memory['limit_bytes']*.85:reasons.append('工作器不可回收工作集超过内存上限85%')
    if memory.get('stall_avg10',0)>=2:reasons.append('工作器出现持续内存回收等待')
    # Falling limits stop new admissions; in-flight operations finish safely.
    return {'configured':values,'effective':{k:1 for k in values} if reasons else values,'reasons':reasons,'worker_memory':memory}

def limits(cfg):return decision(cfg)['effective']

def snapshot(cfg):
    info=host()
    recommendation='balanced' if info['cpu_threads']>=4 and info['memory_available_mib']>=2048 else 'quiet'
    activity=db.setting('queue_activity',{})
    import time
    age=max(0,int(time.time()-activity.get('at',0)))
    # The API is a different cgroup. Never present its memory decision as the
    # worker's live admission setting when the worker heartbeat is missing.
    with db.tx() as c:
        waiting=c.execute("SELECT count(*) FILTER(WHERE state='searching' AND next_run<=now() AND coalesce(context->>'dispatch_hold','false')<>'true') AS ready,count(*) FILTER(WHERE state NOT IN ('completed','failed','cancelled') AND next_run>now()) AS deferred,count(*) FILTER(WHERE state='blocked' AND context->>'dispatch_hold'='true') AS held FROM jobs WHERE archived_at IS NULL AND NOT cancel_requested").fetchone()
        waiting['recognition_queued']=c.execute("SELECT count(*) AS n FROM resource_automation WHERE state='queued'").fetchone()['n']
    return {'host':info,'recommended':recommendation,'presets':PRESETS,'configured':configured(cfg),'waiting':waiting,
            'effective':activity.get('effective',{}),'activity':activity,'heartbeat_age_seconds':age,'stale':age>=30,
            'reasons':activity.get('reasons',[]),'worker_memory':activity.get('worker_memory',{}),
            'note':'设定上限、实际准入和在途任务分别统计。仅真实工作集、持续内存等待或CPU/IO压力触发降档；可回收文件缓存不单独触发。账号间隔、每盘槽位、下载并发、空间水位及单路Emby后台探测独立生效；降档不打断进行中操作。'}
