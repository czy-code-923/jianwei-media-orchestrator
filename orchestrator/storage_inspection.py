"""Account for local payloads; only discard independently verified failed copies."""
import hashlib
import os
import time
import uuid
from pathlib import Path
from fastapi import Depends,HTTPException
from pydantic import BaseModel
from psycopg.types.json import Jsonb
from . import db,config
from .adapters import OpenList,Deferred
from .security import local_path

def usage(folder):
    allocated=logical=count=0
    for root,dirs,files in os.walk(folder,followlinks=False):
        dirs[:]=[d for d in dirs if not (Path(root)/d).is_symlink()]
        for name in files:
            p=Path(root)/name
            if p.is_symlink():continue
            try:s=p.stat()
            except FileNotFoundError:continue
            allocated+=getattr(s,'st_blocks',(s.st_size+511)//512)*512;logical+=s.st_size;count+=1
            if count>=10000:return {'allocated':allocated,'logical':logical,'files':count,'bounded':True}
    return {'allocated':allocated,'logical':logical,'files':count,'bounded':False}

def inventory():
    with db.tx() as c:
        jobs={str(r['id']):r for r in c.execute('SELECT id,title,state,policy,context FROM jobs').fetchall()}
        tasks=c.execute("SELECT t.id,t.state,t.source_id,t.context,r.size,r.emby_item_id FROM replica_tasks t JOIN resources r ON r.id=t.source_id WHERE t.state='failed' ORDER BY t.updated_at DESC LIMIT 30").fetchall()
    groups=[]
    for p in sorted((config.ROOT/'downloads').iterdir()):
        if p.is_symlink():continue
        j=jobs.get(p.name);detail=usage(p) if p.is_dir() else {'allocated':p.stat().st_blocks*512,'logical':p.stat().st_size,'files':1}
        reason='已暂停或未完成下载，尚无完整远端凭证' if j and j['state']!='completed' else 'PT下载源保留，与独立上传暂存不同；停止保种不等于删除源文件' if j and j['context'].get('seeding') else '下载源文件；需要核实归属与远端凭证，未自动删除'
        groups.append({'id':p.name,'title':j['title'] if j else p.name,'state':j['state'] if j else 'untracked','reason':reason,**detail})
    replicas=[]
    for t in tasks:
        p=config.ROOT/'staging'/'replicas'/str(t['id'])/'payload.part'
        if p.is_file() and not p.is_symlink():replicas.append({'id':str(t['id']),'bytes':p.stat().st_size,'complete':p.stat().st_size==t['size'],'media_id':t['emby_item_id'],'reason':'失败副本断点；可在重新核实主盘文件后丢弃暂存，保留原下载源'})
    return {'areas':{name:usage(config.ROOT/name) for name in ['downloads','staging','metadata']},'downloads':groups,'failed_replicas':replicas,'policy':config.DEFAULT_POLICY|db.setting('policy',{})}

def discard_failed(task_id):
    with db.tx() as c:
        task=c.execute('SELECT * FROM replica_tasks WHERE id=%s FOR UPDATE',(task_id,)).fetchone()
        if not task or task['state']!='failed' or task['lease_until'] and c.execute('SELECT %s>now() AS busy',(task['lease_until'],)).fetchone()['busy']:raise HTTPException(409,'只清理没有活动租约的失败副本')
        source=c.execute('SELECT * FROM resources WHERE id=%s AND available AND retired_at IS NULL AND verified_at IS NOT NULL',(task['source_id'],)).fetchone()
    if not source or not source['emby_item_id']:raise HTTPException(409,'主盘资源未完成验证，保留本地')
    labels=source['labels']
    if not labels.get('library_path') or not Path(labels['library_path']).is_file() or not labels.get('metadata_path') or not Path(labels['metadata_path']).is_dir():raise HTTPException(409,'本地STRM或元数据凭证不完整，保留本地')
    account=next((r for r in db.connectors('openlist') if r['id']==source['connector_id']),None)
    if not account:raise HTTPException(409,'主盘账号当前不可用，保留本地')
    p=config.ROOT/'staging'/'replicas'/str(task_id)/'payload.part'
    if not p.exists():return {'ok':True,'deleted_bytes':0,'message':'该暂存已经清理'}
    p=local_path(p,[config.ROOT/'staging'/'replicas']);before=p.stat()
    if before.st_nlink!=1 or time.time()-before.st_mtime<30 or before.st_size!=source['size']:raise HTTPException(409,'文件尚未完整稳定或存在硬链接，保留本地')
    remote=OpenList(account).stat(source['path'])
    if remote.get('is_dir') or int(remote.get('size',-1))!=before.st_size:raise HTTPException(409,'主盘大小校验未通过，保留本地')
    with p.open('rb') as f:checksum=hashlib.file_digest(f,'sha256').hexdigest()
    if task['context'].get('local_sha256') and checksum!=task['context']['local_sha256']:raise HTTPException(409,'本地文件校验不符，保留本地')
    proof={'size':before.st_size,'inode':before.st_ino,'device':before.st_dev,'mtime_ns':before.st_mtime_ns,'sha256':checksum,'primary_resource':str(source['id']),'primary_verified':True}
    with db.tx() as c:
        fresh=c.execute('SELECT state,lease_until>now() AS busy FROM replica_tasks WHERE id=%s FOR UPDATE',(task_id,)).fetchone()
        if fresh['state']!='failed' or fresh['busy']:raise HTTPException(409,'副本任务状态已变化，请刷新')
        c.execute('UPDATE replica_tasks SET context=context||%s WHERE id=%s',(Jsonb({'discard_proof':proof}),task_id))
    with db.tx() as c:
        fresh=c.execute('SELECT state,lease_until>now() AS busy FROM replica_tasks WHERE id=%s FOR UPDATE',(task_id,)).fetchone()
        if fresh['state']!='failed' or fresh['busy']:raise HTTPException(409,'副本任务已变化，保留本地')
        current=p.stat()
        if (current.st_ino,current.st_dev,current.st_mtime_ns,current.st_size,current.st_nlink)!=(before.st_ino,before.st_dev,before.st_mtime_ns,before.st_size,1):raise HTTPException(409,'文件发生变化，已保留')
        p.unlink()
        c.execute('UPDATE replica_tasks SET context=context||%s WHERE id=%s',(Jsonb({'local_discarded':True}),task_id))
        db.audit('replica_local_cleanup','主盘和本地校验通过，已丢弃失败副本独立暂存；原保种源与主盘不变',task_id,{'bytes':before.st_size},conn=c)
    return {'ok':True,'deleted_bytes':before.st_size,'message':'主盘已复核，失败副本暂存已清理，原下载源保留'}

class Confirm(BaseModel):
    confirm:bool=False

def install(app,admin):
    @app.get('/api/storage/inventory',dependencies=[Depends(admin)])
    def get_inventory():return inventory()
    @app.post('/api/storage/replicas/{task_id}/cleanup',dependencies=[Depends(admin)])
    def cleanup(task_id:uuid.UUID,body:Confirm):
        if not body.confirm:raise HTTPException(400,'请确认仅清理失败副本的独立暂存')
        try:return discard_failed(task_id)
        except Deferred as e:raise HTTPException(429,e.safe_message,headers={'Retry-After':str(max(1,e.retry_after))}) from e
