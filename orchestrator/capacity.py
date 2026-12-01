"""Disk admission reserves both download and independent upload staging."""
import os,shutil
from . import db,config
from .adapters import Deferred

def usage(path):
    size=0
    for root,dirs,files in os.walk(path,followlinks=False):
        dirs[:]=[x for x in dirs if not os.path.islink(os.path.join(root,x))]
        for file in files:
            p=os.path.join(root,file)
            if not os.path.islink(p):size+=os.stat(p).st_size
    return size

def status():
    disk=shutil.disk_usage(config.ROOT);policy=config.DEFAULT_POLICY|db.setting('policy',{})
    floor=max(int(policy.get('min_free_gb',50)*1024**3),int(disk.total*.15))
    usable=max(0,disk.free-floor)
    return {'total':disk.total,'used':disk.used,'free':disk.free,'reserve':floor,'usable':usable,'recommended_file_gb':min(100,max(1,int(usable/1024**3/3))),
            'paths':{'metadata':str(config.ROOT/'metadata'),'downloads':str(config.ROOT/'downloads'),'staging':str(config.ROOT/'staging'),'library':str(config.ROOT/'library')}}

def admit(job,expected):
    with db.tx() as c:
        c.execute('SELECT pg_advisory_xact_lock(67922119)')
        disk=status();reserved=0
        rows=c.execute("SELECT j.id,j.policy,r.bytes FROM jobs j JOIN disk_reservations r ON r.job_id=j.id WHERE j.id<>%s AND j.state IN ('downloading','uploading','verifying','importing')",(job['id'],)).fetchall()
        for row in rows:
            used=sum(usage(config.ROOT/name/str(row['id'])) for name in ('downloads','staging'))
            reserved+=max(0,row['bytes']-used)
        # Source + isolated staging + managed driver's upload temporary file.
        cost=int(expected)*(3 if job['policy']['mode']=='upload_then_delete' else 1)
        used=sum(usage(config.ROOT/name/str(job['id'])) for name in ('downloads','staging'))
        if cost-used+reserved>disk['usable']:raise Deferred('SSD可用空间不足以同时容纳下载、上传暂存与安全水位；等待清理或改用直存网盘',retry_after=600)
        if expected>float(job['policy'].get('local_max_file_gb',100))*1024**3:raise Deferred('超出本地单文件预算；可调整SSD策略或使用网盘直存',retry_after=3600)
        c.execute('INSERT INTO disk_reservations(job_id,bytes) VALUES(%s,%s) ON CONFLICT(job_id) DO UPDATE SET bytes=excluded.bytes,updated_at=now()',(job['id'],cost))

def install(app,admin):
    from fastapi import Depends
    @app.get('/api/storage/status',dependencies=[Depends(admin)])
    def view():return status()
