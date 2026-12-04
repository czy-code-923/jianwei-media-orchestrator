"""Explicit seed retention and durable, fenced deletion of owned local sources."""
import time,uuid
from pathlib import Path
import threading
from fastapi import HTTPException
from psycopg.types.json import Jsonb
from . import db,config
from .adapters import adapter,OpenList,Deferred
from .security import local_path,redacted_error

TERMINAL={'completed','cancelled','failed'}

def effective(job):
    cfg=config.DEFAULT_POLICY|db.setting('policy',{});p=job['policy']
    seed=p.get('seed_override')
    if seed is None:seed=bool(p.get('manual_seed')) or cfg['seed_enabled']
    retain=p.get('retain_source_override')
    if retain is None:retain=cfg['retain_seeding']
    return {'seed_enabled':bool(seed),'retain_source':bool(retain)}

def no_pending(c,jid):
    if c.execute("SELECT 1 FROM download_deletions WHERE job_id=%s AND state IN ('queued','detached')",(jid,)).fetchone():raise HTTPException(409,'本地源处理正在执行，请等待结果后再启动或修改种子')

def identity(torrent):
    ids=[]
    for tag in str(torrent.get('tags','')).split(','):
        tag=tag.strip()
        if tag.startswith('jw-'):
            try:ids.append(uuid.UUID(tag[3:]))
            except ValueError:pass
    if len(set(ids))!=1:raise HTTPException(409,'种子归属不唯一，不能删除本地源')
    return ids[0]

def job_for(torrent):
    jid=identity(torrent)
    with db.tx() as c:return c.execute('SELECT * FROM jobs WHERE id=%s',(jid,)).fetchone()

def set_policy(torrent,seed=None,retain=None):
    jid=identity(torrent)
    with db.tx() as c:
        c.execute('SELECT id FROM jobs WHERE id=%s FOR UPDATE',(jid,))
        pending=c.execute("SELECT * FROM download_deletions WHERE job_id=%s AND state IN ('queued','detached') FOR UPDATE",(jid,)).fetchall()
        if pending:raise HTTPException(409,'本地源处理正在执行，请等待完成后再修改单种子设置')
        if not c.execute('UPDATE jobs SET policy=policy||%s WHERE id=%s RETURNING id',(Jsonb({'seed_override':seed,'retain_source_override':retain,'manual_seed':False}),jid)).fetchone():raise HTTPException(409,'流水线记录已清理，不能设置继承策略；仍可明确选择删种留文件或全删')
        db.audit('seed_policy','已设置单种子保种与本地源策略，空值继承全局',jid,{'seed':seed,'retain':retain},conn=c)

def request(row,torrent,mode,force=False):
    jid=identity(torrent);job=job_for(torrent)
    if mode not in ('auto','all','keep'):raise HTTPException(400,'未知删除策略')
    if job and job['state'] not in TERMINAL:raise HTTPException(409,'任务仍在执行，请先在任务流水线取消，再删除种子和本地源')
    if mode=='auto' and (not job or job['state']!='completed' or job['policy'].get('mode')!='upload_then_delete' or not job['policy'].get('delete_after_upload') or any(effective(job).values())):return None
    with db.tx() as c:
        c.execute('SELECT pg_advisory_xact_lock(hashtextextended(%s,0))',('seed:'+str(row['id'])+':'+torrent['hash'],))
        fresh=c.execute('SELECT state FROM jobs WHERE id=%s FOR UPDATE',(jid,)).fetchone()
        if fresh and fresh['state'] not in TERMINAL:raise HTTPException(409,'任务已恢复执行，请先取消任务')
        old=c.execute("SELECT id,state FROM download_deletions WHERE connector_id=%s AND torrent_hash=%s FOR UPDATE",(row['id'],torrent['hash'])).fetchone()
        if old and mode=='auto' and old['state']=='failed' and not force:return None
        if old and old['state'] not in ('failed','completed'):return old['id']
        if mode=='keep' and job:c.execute("UPDATE jobs SET policy=policy||'{\"retain_source_override\":true}' WHERE id=%s",(jid,))
        task=old['id'] if old else uuid.uuid4()
        c.execute("INSERT INTO download_deletions(id,connector_id,torrent_hash,job_id,mode,name) VALUES(%s,%s,%s,%s,%s,%s) ON CONFLICT(connector_id,torrent_hash) DO UPDATE SET mode=excluded.mode,state='queued',proof='{}',error='',lease_until=NULL,updated_at=now()",(task,row['id'],torrent['hash'],jid,mode,torrent['name']))
        db.audit('download_delete_requested','已提交下载源处理：'+mode,jid,{'task':str(task)},conn=c)
    return task

def files(torrent,jid):
    owned=config.ROOT/'downloads'/str(jid)
    # qBittorrent is detached with deleteFiles=false. Only our verified local
    # paths are unlinked; neither a driver nor qBittorrent chooses delete roots.
    if Path(torrent['save_path']).absolute()!=owned.absolute() or owned.is_symlink():raise HTTPException(409,'下载目录不属于此任务，禁止删除')
    result=[]
    if not owned.exists():return result
    for p in owned.rglob('*'):
        if p.is_symlink():raise HTTPException(409,'下载目录含符号链接，保留文件并人工处理')
        if not p.is_file():continue
        p=local_path(p,[owned]);s=p.stat()
        if s.st_nlink!=1:raise HTTPException(409,'下载源存在硬链接，禁止自动删除')
        if time.time()-s.st_mtime<30:raise Deferred('下载源尚未稳定，稍后核实',retry_after=60)
        result.append({'path':str(p),'size':s.st_size,'inode':s.st_ino,'device':s.st_dev,'mtime':s.st_mtime_ns})
        if len(result)>2000:raise HTTPException(409,'文件超过安全批次上限，保留并人工处理')
    return result

def verify_remote(job,plans):
    entries={f.get('source'):f for f in job['context'].get('files',[])}
    accounts={str(r['id']):r for r in db.connectors('openlist')}
    for p in plans:
        entry=entries.get(p['path'])
        if not entry or not entry.get('id'):raise HTTPException(409,'仍有未入库文件，自动清理保留全部源；可明确选择单种子全删')
        with db.tx() as c:r=c.execute('SELECT * FROM resources WHERE id=%s AND available AND retired_at IS NULL AND verified_at IS NOT NULL',(entry['id'],)).fetchone()
        if not r or not r['emby_item_id'] or r['size']!=p['size'] or not r['connector_id']:raise HTTPException(409,'远端资源或原生入库凭证不足，保留本地')
        if not Path(r['labels'].get('library_path','')).is_file() or not Path(r['labels'].get('metadata_path','')).is_dir():raise HTTPException(409,'STRM或SSD元数据凭证不完整，保留源文件')
        account=accounts.get(str(r['connector_id']))
        if not account:raise HTTPException(409,'主盘未启用，保留本地')
        remote=OpenList(account).stat(r['path'])
        if remote.get('is_dir') or int(remote.get('size',-1))!=p['size']:raise HTTPException(409,'主盘大小复核失败，保留本地')
        p['resource']=str(r['id']);p['mapping_version']=r['mapping_version'];p['remote_verified']=True

def execute(task,row,qb,torrent):
    with db.tx() as c:job=c.execute('SELECT * FROM jobs WHERE id=%s',(task['job_id'],)).fetchone()
    if task['mode']=='auto' and (not job or any(effective(job).values())):raise HTTPException(409,'保种或保留策略已改变，已停止自动清理')
    if job and job['state'] not in TERMINAL:raise HTTPException(409,'任务重新执行中，保留下载源')
    plans=task['proof'].get('files')
    if plans is None:
        if torrent:
            if task['mode']!='keep' and any(t['hash']!=torrent['hash'] and t.get('save_path')==torrent.get('save_path') for t in qb.api('GET','torrents/info').json()):raise HTTPException(409,'其他种子仍共用此目录，请先解除共用，保留本地源')
            qb.stop(task['torrent_hash'])
        if not torrent:
            # An intent prepared before detaching is recoverable. An unrelated
            # missing torrent without a durable plan is never evidence to delete.
            if task['mode']=='keep':plans=[]
            else:raise HTTPException(409,'种子已不在下载器且无删除凭证，保留本地')
        else:plans=[] if task['mode']=='keep' else files(torrent,task['job_id'])
        if task['mode']=='auto':verify_remote(job,plans)
        with db.tx() as c:
            assert_owner(c,task)
            paths=[p['path'] for p in plans]
            if paths and c.execute("SELECT 1 FROM resources WHERE connector_id IS NULL AND available AND path=ANY(%s) LIMIT 1",(paths,)).fetchone():raise HTTPException(409,'下载源仍是本地媒体库的播放文件，请从资源与映射处理')
            if paths and c.execute("SELECT 1 FROM jobs j CROSS JOIN LATERAL jsonb_array_elements(coalesce(j.context->'files','[]')) f WHERE j.id<>%s AND j.state NOT IN ('completed','failed','cancelled') AND f->>'source'=ANY(%s) LIMIT 1",(task['job_id'],paths)).fetchone():raise HTTPException(409,'其他执行任务仍引用这些文件，保留本地')
            c.execute('UPDATE download_deletions SET proof=%s,lease_until=now()+interval \'5 minutes\' WHERE id=%s',(Jsonb({'files':plans,'prepared_at':int(time.time()),'owned_source':True}),task['id']))
    if torrent:
        with db.tx() as c:
            current=c.execute('SELECT * FROM jobs WHERE id=%s FOR UPDATE',(task['job_id'],)).fetchone()
            assert_owner(c,task)
            if current and current['state'] not in TERMINAL:raise HTTPException(409,'任务已重新执行，保留下载源')
            if task['mode']=='auto' and (not current or any(effective(current).values())):raise HTTPException(409,'全局或单种子保留策略已改变，保留下载源')
        qb.stop(task['torrent_hash'])
        qb.api('POST','torrents/delete',data={'hashes':task['torrent_hash'],'deleteFiles':'false'})
        if qb.api('GET','torrents/info',params={'hashes':task['torrent_hash']}).json():raise Deferred('等待下载器释放文件，已保留删除凭证',retry_after=15)
    with db.tx() as c:
        assert_owner(c,task)
        c.execute("UPDATE download_deletions SET state='detached' WHERE id=%s",(task['id'],))
    deleted=0
    for plan in plans:
        p=local_path(plan['path'],[config.ROOT/'downloads'/str(task['job_id'])],exists=False)
        if not p.exists():continue
        s=p.stat()
        if (s.st_ino,s.st_dev,s.st_size,s.st_mtime_ns,s.st_nlink)!=(plan['inode'],plan['device'],plan['size'],plan['mtime'],1):raise HTTPException(409,'文件在校验后变化，已保留剩余文件')
        with db.tx() as c:
            fresh=c.execute('SELECT * FROM jobs WHERE id=%s FOR UPDATE',(task['job_id'],)).fetchone()
            if fresh and fresh['state'] not in TERMINAL:raise HTTPException(409,'任务已恢复执行，停止清理')
            owner=c.execute('SELECT owner,lease_until>now() AS live FROM download_deletions WHERE id=%s FOR UPDATE',(task['id'],)).fetchone()
            if not owner['live'] or owner['owner']!=task['owner']:raise Deferred('清理租约已转移，保留文件',retry_after=30)
            if task['mode']=='auto':
                latest=c.execute('SELECT * FROM jobs WHERE id=%s',(task['job_id'],)).fetchone()
                if not latest or any(effective(latest).values()):raise HTTPException(409,'保留策略已改变，停止清理')
                resource=c.execute('SELECT available,mapping_version FROM resources WHERE id=%s AND retired_at IS NULL',(plan['resource'],)).fetchone()
                if not resource or not resource['available'] or resource['mapping_version']!=plan['mapping_version']:raise HTTPException(409,'远端映射已改变，保留源文件')
            p.unlink();deleted+=plan['size']
    owned=config.ROOT/'downloads'/str(task['job_id'])
    if owned.exists():
        for p in sorted([p for p in owned.rglob('*') if p.is_dir()],key=lambda p:len(p.parts),reverse=True):
            try:p.rmdir()
            except OSError:pass
        try:owned.rmdir()
        except OSError:pass
    with db.tx() as c:
        owner=c.execute('SELECT owner,lease_until>now() AS live FROM download_deletions WHERE id=%s FOR UPDATE',(task['id'],)).fetchone()
        if not owner['live'] or owner['owner']!=task['owner']:raise Deferred('清理租约已转移，请刷新状态',retry_after=30)
        c.execute("UPDATE download_deletions SET state='completed',error='',lease_until=NULL,updated_at=now() WHERE id=%s",(task['id'],))
        c.execute('UPDATE jobs SET context=context||%s WHERE id=%s',(Jsonb({'download_source_cleanup':{'state':'kept' if task['mode']=='keep' else 'deleted','task':str(task['id'])}}),task['job_id']))
        db.audit('download_source_cleanup','仅删种保留文件' if task['mode']=='keep' else '已删除种子与核实的本地源；网盘、元数据与映射保留',task['job_id'],{'bytes':deleted,'mode':task['mode']},conn=c)

def one():
    rows=db.connectors('qbittorrent')
    for row in rows:
        qb=adapter(row)
        with db.tx() as c:task=c.execute("UPDATE download_deletions SET owner=%s,lease_until=now()+interval '5 minutes' WHERE id=(SELECT id FROM download_deletions WHERE connector_id=%s AND state IN ('queued','detached') AND (lease_until IS NULL OR lease_until<now()) ORDER BY updated_at FOR UPDATE SKIP LOCKED LIMIT 1) RETURNING *",(str(uuid.uuid4()),row['id'])).fetchone()
        if task:
            stop=threading.Event()
            def heartbeat():
                while not stop.wait(25):
                    with db.tx() as c:c.execute("UPDATE download_deletions SET lease_until=now()+interval '5 minutes' WHERE id=%s AND owner=%s",(task['id'],task['owner']))
            thread=threading.Thread(target=heartbeat,daemon=True);thread.start()
            try:
                items=qb.api('GET','torrents/info',params={'hashes':task['torrent_hash']}).json()
                execute(task,row,qb,items[0] if items else None)
            except Exception as error:
                with db.tx() as c:c.execute("UPDATE download_deletions SET state=%s,error=%s,lease_until=CASE WHEN %s THEN now()+interval '30 seconds' ELSE NULL END,updated_at=now() WHERE id=%s AND owner=%s",('queued' if isinstance(error,Deferred) else 'failed',str(error.detail) if isinstance(error,HTTPException) else redacted_error(error),isinstance(error,Deferred),task['id'],task['owner']))
                if not isinstance(error,Deferred):db.audit('worker_error','下载源清理已保留文件：'+(str(error.detail) if isinstance(error,HTTPException) else redacted_error(error)),task['id'])
            finally:stop.set();thread.join(timeout=1)
            return True
        # One completed owned torrent at a time; explicit keep/seed overrides
        # survive global changes, and active or unverified jobs are never purged.
        cfg=config.DEFAULT_POLICY|db.setting('policy',{})
        with db.tx() as c:eligible=c.execute("SELECT * FROM jobs WHERE state='completed' AND policy->>'mode'='upload_then_delete' AND policy->>'delete_after_upload'='true' AND context ? 'seeding' AND NOT context ? 'download_source_cleanup' AND NOT coalesce((policy->>'seed_override')::boolean,coalesce((policy->>'manual_seed')::boolean,false) OR %s) AND NOT coalesce((policy->>'retain_source_override')::boolean,%s) ORDER BY updated_at LIMIT 100",(cfg['seed_enabled'],cfg['retain_seeding'])).fetchall()
        if not eligible:continue
        torrents=qb.api('GET','torrents/info',params={'filter':'completed'}).json()
        for t in torrents:
            try:
                if identity(t) in {r['id'] for r in eligible} and request(row,t,'auto'):return True
            except HTTPException:continue
    return False

def assert_owner(c,task):
    owner=c.execute('SELECT owner,lease_until>now() AS live FROM download_deletions WHERE id=%s FOR UPDATE',(task['id'],)).fetchone()
    if not owner or not owner['live'] or owner['owner']!=task['owner']:raise Deferred('本地源处理租约已转移，停止操作',retry_after=30)
