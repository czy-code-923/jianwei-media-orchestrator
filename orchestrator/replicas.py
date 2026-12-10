"""受预算约束的热门等价副本。保留原生媒体身份，跨盘复制不重建 Emby 条目。"""
import hashlib
import json
import os
import shutil
import threading
import time
import uuid
from contextlib import contextmanager
from typing import Literal
from pathlib import Path
from urllib.parse import urljoin
import httpx
from fastapi import Depends,HTTPException
from pydantic import BaseModel,Field
from psycopg.types.json import Jsonb
from . import db,config,workflow
from .adapters import OpenList,UpstreamError,Deferred
from .security import digest,local_path,cloud_path,safe_name,endpoint,redacted_error

DEFAULT={'warm_on_play':False,'cloud_copy_method':'auto','redirect_only':False,'dynamic_enabled':False,'pressure_ratio':.8,'auto_targets':True,'allow_server_copy':False,'retention_days':3,'min_free_gb':20,'mirror_budget_gb':2000,'auto_replicate':False,'hot_threshold':2,'max_replicas':3,'target_accounts':[],'daily_budget_gb':5000,'copy_limit_kib':4096,'overflow':'retry','retry_after':10}

def policy():
    value=DEFAULT|db.setting('gateway_policy',{})
    value.setdefault('cloud_share_protocol','web')
    value.setdefault('baseline_enabled',False)
    value.setdefault('primary_delete_cascade',False)
    value.setdefault('primary_check_seconds',120)
    value.setdefault('spillover_wait_seconds',0)
    for key,default in {'hot_pool_enabled':False,'hot_pool_limit':20,'hot_pool_budget_gb':500,'hot_pool_window_days':7}.items():value.setdefault(key,default)
    for k in ('hot_retention_days','cold_retention_days'):value.setdefault(k,value['retention_days'])
    return value

def enqueue(source_id,target_id,retention_days=0,dynamic=False,purpose='manual'):
    cfg=policy()
    with db.tx() as c:
        c.execute('SELECT pg_advisory_xact_lock(67922111)')
        source=c.execute('SELECT * FROM resources WHERE id=%s AND available AND verified_at IS NOT NULL',(source_id,)).fetchone()
        if source and source['labels'].get('owned_replica'):
            anchor=source['labels'].get('strm_anchor') or source['labels'].get('replica_of')
            try:anchor=uuid.UUID(str(anchor))
            except ValueError:raise HTTPException(409,'副本缺少原始主盘凭证，请先恢复主盘映射') from None
            primary=c.execute('SELECT * FROM resources WHERE id=%s AND available AND retired_at IS NULL AND verified_at IS NOT NULL',(anchor,)).fetchone()
            if not primary or primary['labels'].get('owned_replica') or any(primary[k]!=source[k] for k in ('emby_item_id','emby_source_id','size','provider_hash')):raise HTTPException(409,'原始主盘凭证暂不可用，保留现有副本播放；请先恢复或重新绑定主盘')
            source=primary;source_id=primary['id']
        target=c.execute("SELECT * FROM connectors WHERE id=%s AND kind='openlist' AND enabled",(target_id,)).fetchone()
        if not source or not source['connector_id'] or not source['emby_item_id']:raise HTTPException(409,'请选择已校验并映射至 Emby 的网盘资源')
        if not target or target['config'].get('provider_capabilities',{}).get('no_upload') or not target['config'].get('redirect_compatible'):
            raise HTTPException(409,'目标账号需可上传并通过 302 直链能力验证')
        if source['connector_id']==target_id:raise HTTPException(409,'源账号与目标账号相同，无需复制')
        if target['config'].get('playback_enabled') is False or target['config'].get('receive_mirror') is False:raise HTTPException(409,'目标账号已关闭播放或接收副本')
        source_account=c.execute('SELECT * FROM connectors WHERE id=%s',(source['connector_id'],)).fetchone()
        from .dynamic_mirrors import native
        method='cloud115' if source_account and native(source_account,target) and source.get('provider_hash') else 'server'
        from . import share_mirrors
        if method=='cloud115' and cfg.get('cloud_copy_method','auto')!='rapid' and share_mirrors.ready(source_account):method='share115'
        if cfg.get('cloud_copy_method')=='share' and method=='cloud115':raise HTTPException(409,'来源账号尚未完成分享创建/撤销验证，请在网盘账号验证或改用自动/散列模式')
        if dynamic and method=='server' and not cfg.get('allow_server_copy'):raise HTTPException(409,'来源暂不支持已验证的同类云端转存；服务器复制未启用')
        context={'retention_days':retention_days,'dynamic':dynamic,'method':method,'purpose':purpose,'share_generation':str(uuid.uuid4())}
        if method=='share115':context['share_receive_protocol']=cfg.get('cloud_share_protocol','web')
        existing=c.execute('SELECT id FROM resources WHERE emby_item_id=%s AND emby_source_id=%s AND connector_id=%s AND available AND verified_at IS NOT NULL',(source['emby_item_id'],source['emby_source_id'],target_id)).fetchone()
        if existing:return {'skipped':True,'resource_id':str(existing['id'])}
        old=c.execute('SELECT * FROM replica_tasks WHERE source_id=%s AND target_id=%s',(source_id,target_id)).fetchone()
        if old and old['state'] not in ('failed','expired'):
            if purpose=='playback_pressure' and old['state']!='completed':
                c.execute("UPDATE replica_tasks SET context=context||'{\"playback_priority\":true}'::jsonb WHERE id=%s",(old['id'],))
            return {'id':str(old['id']),'state':old['state']}
        if old:
            unresolved=c.execute("SELECT 1 FROM cloud_share_receipts WHERE task_id=%s AND state<>'revoked' LIMIT 1",(old['id'],)).fetchone()
            if unresolved:raise HTTPException(409,'上次副本分享尚未确认撤销，请先处理分享验证告警；未重复创建分享')
            for field in ('target_cid','remote','directory_name','directory_pool_reserved'):
                if old['context'].get(field):context[field]=old['context'][field]
        budget=c.execute("SELECT coalesce(sum(r.size),0) AS n FROM replica_tasks t JOIN resources r ON r.id=t.source_id WHERE t.created_at>=date_trunc('day',now()) AND t.state<>'failed'").fetchone()['n']
        if budget+source['size']>float(cfg['daily_budget_gb'])*1024**3:raise HTTPException(409,'副本每日容量预算已满，请调整预算或次日再试')
        if purpose=='hot_pool':
            # Serialized with every other enqueue; retained, expired-but-not-
            # deleted and in-flight pool copies all consume the same hard cap.
            occupied=c.execute("""SELECT coalesce(sum(r.size),0) AS n FROM resources r JOIN replica_tasks t
              ON t.id::text=r.labels->>'replica_task' WHERE r.retired_at IS NULL AND r.labels->>'owned_replica'='true'
              AND t.context->>'purpose' IN ('hot_pool','baseline')""").fetchone()['n']
            pending_pool=c.execute("""SELECT coalesce(sum(r.size),0) AS n FROM replica_tasks t JOIN resources r ON r.id=t.source_id
              WHERE t.context->>'purpose' IN ('hot_pool','baseline') AND t.state NOT IN ('completed','failed','expired')""").fetchone()['n']
            if occupied+pending_pool+source['size']>int(cfg['hot_pool_budget_gb'])*1024**3:raise HTTPException(409,'热门轮换池容量已满，等待旧副本到期回收；不继续铺满网盘')
        used=c.execute("SELECT coalesce(sum(size),0) AS n FROM resources WHERE connector_id=%s AND retired_at IS NULL AND labels->>'owned_replica'='true'",(target_id,)).fetchone()['n']
        pending=c.execute("SELECT coalesce(sum(r.size),0) AS n FROM replica_tasks t JOIN resources r ON r.id=t.source_id WHERE t.target_id=%s AND t.state NOT IN ('completed','failed','expired')",(target_id,)).fetchone()['n']
        if used+pending+source['size']>int(cfg['mirror_budget_gb'])*1024**3:raise HTTPException(409,'目标盘的本地副本容量预算已满；等待到期回收或调整副本预算')
        task=uuid.uuid4()
        if old:task=old['id']
        if method in ('cloud115','share115') and not context.get('target_cid'):
            from .mirror_directories import take
            context.update(take(c,target,task))
        if old:
            task=old['id'];c.execute("UPDATE replica_tasks SET state='queued',attempts=0,error='',context=%s,next_run=now(),created_at=now() WHERE id=%s",(Jsonb(context),task))
        else:c.execute('INSERT INTO replica_tasks(id,source_id,target_id,context) VALUES(%s,%s,%s,%s)',(task,source_id,target_id,Jsonb(context)))
        db.audit('replica','已提交等价副本复制，保持 Emby 媒体与版本编号不变',task,{'size':source['size']},conn=c)
    return {'id':str(task),'state':'queued'}

def update(task,state,context,wait=3):
    if wait==3 and context.get('method') in ('cloud115','share115'):wait=0
    with db.tx() as c:c.execute("UPDATE replica_tasks SET state=%s,context=%s,error='',updated_at=now(),next_run=now()+%s*interval '1 second' WHERE id=%s",(state,Jsonb(context),wait,task['id']))

@contextmanager
def download_slot(row):
    """Background transfers share account capacity and leave room to watch."""
    lease=uuid.uuid4();stop=threading.Event()
    with db.tx() as c:
        live=c.execute('SELECT config,enabled FROM connectors WHERE id=%s FOR UPDATE',(row['id'],)).fetchone()
        if not live or not live['enabled']:raise Deferred('源账号已停用，保留副本断点',retry_after=300)
        from . import play_capacity
        if not play_capacity.background_allowed(live['config'],play_capacity.usage(c,row['id'])):raise Deferred('播放优先，后台下载等待共享槽位；断点已保留',retry_after=15)
        c.execute("INSERT INTO account_leases(id,connector_id,scope,expires_at) VALUES(%s,%s,'download',now()+interval '3 minutes')",(lease,row['id']))
    def pulse():
        while not stop.wait(25):
            with db.tx() as c:c.execute("UPDATE account_leases SET expires_at=now()+interval '3 minutes' WHERE id=%s",(lease,))
    thread=threading.Thread(target=pulse,daemon=True);thread.start()
    def check():
        with db.tx() as c:
            live=c.execute('SELECT config,enabled FROM connectors WHERE id=%s',(row['id'],)).fetchone()
            allowed=live and live['enabled'] and play_capacity.background_allowed(live['config'],play_capacity.usage(c,row['id']),own=True)
        if not allowed:raise Deferred('前台请求或限额变更，后台已让出共享槽位并保留断点',retry_after=15)
    try:yield check
    finally:
        stop.set();thread.join(timeout=1)
        with db.tx() as c:c.execute('DELETE FROM account_leases WHERE id=%s',(lease,))

def download(source,row,path,limit,check=None):
    expected=source['size']
    path.parent.mkdir(parents=True,exist_ok=True)
    if path.exists() and (path.is_symlink() or path.stat().st_nlink!=1):raise UpstreamError('副本暂存路径异常',permanent=True)
    offset=path.stat().st_size if path.exists() else 0
    if offset==expected:return
    if offset>expected:raise UpstreamError('副本暂存大小异常',permanent=True)
    from .capacity import status
    disk=status()
    if disk['free']-(expected-offset)*2<disk['reserve']:raise Deferred('副本复制触发SSD安全水位',retry_after=600)
    ua='JianweiReplica/1'
    target=OpenList(row).link(source['path'],ua)
    for redirect in range(4):
        endpoint(target)
        with httpx.Client(timeout=httpx.Timeout(45,read=3),trust_env=False,follow_redirects=False) as client:
            with client.stream('GET',target,headers={'User-Agent':ua,'Range':'bytes='+str(offset)+'-'}) as response:
                if response.status_code in (301,302,303,307,308):
                    target=urljoin(target,response.headers.get('location',''));continue
                if response.status_code not in (200,206):raise UpstreamError('副本源下载暂未成功',response.status_code,120)
                if response.status_code==206:
                    content_range=response.headers.get('content-range','')
                    if not content_range.startswith('bytes '+str(offset)+'-') or not content_range.endswith('/'+str(expected)):raise UpstreamError('副本断点范围未通过校验',permanent=True)
                elif offset:offset=0
                started=time.monotonic();written=0;last_check=started
                with path.open('ab' if offset else 'wb') as f:
                    for chunk in response.iter_bytes(chunk_size=65536):
                        if check and time.monotonic()-last_check>=.5:check();last_check=time.monotonic()
                        if time.monotonic()-started>900:raise Deferred('单轮跨盘传输达到15分钟，保存断点后继续调度其他任务',retry_after=60)
                        if offset+written+len(chunk)>expected:raise UpstreamError('副本下载超出原文件大小',permanent=True)
                        f.write(chunk);written+=len(chunk)
                        delay=written/max(1,limit*1024)-(time.monotonic()-started)
                        if delay>0:time.sleep(min(delay,1))
                    f.flush();os.fsync(f.fileno())
                if path.stat().st_size!=expected:raise UpstreamError('副本下载尚未完成，保留断点')
                return
    raise UpstreamError('副本源重定向次数过多',permanent=True)

def step(task):
    cfg=policy();ctx=task['context']
    with db.tx() as c:
        source=c.execute('SELECT * FROM resources WHERE id=%s AND available AND verified_at IS NOT NULL',(task['source_id'],)).fetchone()
    if not source:raise UpstreamError('源资源已不可用，未生成副本',permanent=True)
    source_account=next((x for x in db.connectors('openlist') if x['id']==source['connector_id']),None)
    target_account=next((x for x in db.connectors('openlist') if x['id']==task['target_id']),None)
    if not source_account or not target_account:raise Deferred('副本账号暂未启用',retry_after=600)
    if ctx.get('method') in ('cloud115','share115') and task['state'] in ('queued','cloud_copying'):
        if ctx.get('method')=='share115':
            from . import share_mirrors
            share_mirrors.step(task,source,source_account,target_account);return
        from . import cloud_mirrors
        cloud_mirrors.step(task,source,source_account,target_account);return
    path=config.ROOT/'staging'/'replicas'/str(task['id'])/'payload.part'
    target=OpenList(target_account)
    from .mirror_directories import folder as owned_folder
    folder=owned_folder(task,target_account)
    remote=ctx.get('remote') or folder+'/'+safe_name(Path(source['path']).name)
    cloud_path(remote,target_account['config']['root'])
    if str(Path(remote).parent)!=folder:raise UpstreamError('副本回执目录越界，未读取或清理其他目录',permanent=True)
    if task['state'] in ('queued','downloading'):
        if task['state']=='queued':update(task,'downloading',ctx)
        if path.exists() and path.stat().st_size==source['size']:download(source,source_account,path,int(cfg['copy_limit_kib']))
        else:
            with download_slot(source_account) as check:download(source,source_account,path,int(cfg['copy_limit_kib']),check)
        with path.open('rb') as file:ctx['local_sha256']=hashlib.file_digest(file,'sha256').hexdigest()
        update(task,'uploading',ctx);return
    if task['state']=='uploading':
        for directory in (folder.rsplit('/',1)[0],folder):
            try:info=target.stat(directory)
            except UpstreamError as e:
                if e.permanent:raise
                target.call('mkdir',{'path':directory})
        try:info=target.stat(remote)
        except UpstreamError as e:
            if e.permanent:raise
            info={}
        if info and int(info.get('size',-1))!=source['size']:raise UpstreamError('副本远端同名大小不符，保留暂存并停止覆盖',permanent=True)
        if not info:
            local_path(path,[config.ROOT/'staging'/'replicas'])
            target.upload(path,remote,int(cfg['copy_limit_kib']))
        ctx['remote']=remote;ctx['size']=source['size']
        update(task,'verifying',ctx,30);return
    if task['state']=='verifying':
        from .mirror_runtime import copy_proof
        proof=copy_proof(task,source,target_account,remote) if ctx.get('method')=='share115' else None
        info={'size':source['size'],'is_dir':False} if proof else target.stat(remote)
        if int(info.get('size',-1))!=source['size'] or info.get('is_dir'):raise UpstreamError('副本远端大小尚未通过校验')
        from .reconcile import fingerprint
        fid,sha=fingerprint(info)
        if ctx.get('method') in ('cloud115','share115') and sha and sha.lower()!=source['provider_hash'].lower():raise UpstreamError('云端副本强散列不一致',permanent=True)
        from .mirror_runtime import playback_client,prime_link
        play_client=playback_client(ctx);verify_ua=play_client.get('ua') or 'JianweiReplica/1'
        if proof and ctx.get('remote_pickcode'):
            from .cloud_links import download
            link=download(target_account,ctx['remote_fid'],ctx['remote_pickcode'],Path(remote).name,source['size'],verify_ua,priority=bool(play_client))
        else:link=target.link(remote,verify_ua)
        endpoint(link)
        from .adapters import VerifiedMediaURL
        already_proven=isinstance(link,VerifiedMediaURL) and link.verified_ua==verify_ua and link.verified_total_size==source['size']
        if not already_proven:
            with httpx.Client(timeout=20,trust_env=False,follow_redirects=False) as client:
                with client.stream('GET',link,headers={'User-Agent':verify_ua,'Range':'bytes=0-0'}) as response:
                    if response.status_code not in (200,206):raise UpstreamError('副本直链可用性尚未确认',response.status_code)
                    if response.status_code==206 and not response.headers.get('content-range','').endswith('/'+str(source['size'])):raise UpstreamError('副本直链大小与源不一致')
                    if not next(response.iter_bytes(chunk_size=1),b''):raise UpstreamError('副本直链返回空内容')
        resource_id=uuid.uuid4()
        with db.tx() as c:
            labels={k:v for k,v in source['labels'].items() if k not in ('owned_replica','replica_task','replica_of','replica_verified_at','retention_days')}|{'replica_of':str(source['id']),'strm_anchor':source['labels'].get('strm_anchor') or str(source['id'])}
            saved=c.execute('INSERT INTO resources(id,asset_key,connector_id,path,size,identity,labels,emby_item_id,emby_source_id,verified_at) VALUES(%s,%s,%s,%s,%s,%s,%s,%s,%s,now()) ON CONFLICT(COALESCE(connector_id,\'00000000-0000-0000-0000-000000000000\'::uuid),path) DO UPDATE SET available=true,verified_at=now() RETURNING id',
                            (resource_id,source['asset_key'],target_account['id'],remote,source['size'],Jsonb(source['identity']),Jsonb(labels),source['emby_item_id'],source['emby_source_id'])).fetchone()
            c.execute('UPDATE resources SET provider_hash=%s,provider_file_id=%s WHERE id=%s',(source['provider_hash'],ctx.get('remote_fid') or fid or '',saved['id']))
            if proof and ctx.get('remote_pickcode'):
                from .cloud_links import remember
                remember({'path':remote,'size':source['size'],'provider_hash':source['provider_hash'],'provider_file_id':ctx['remote_fid']},target_account,ctx['remote_fid'],ctx['remote_pickcode'])
            ctx['resource_id']=str(saved['id']);ctx['verified']=True
            days=int(ctx.get('retention_days',0))
            # Replaying verification after a crash must not extend an already
            # committed retention deadline.
            prior=c.execute('SELECT expires_at,retired_at,labels FROM resources WHERE id=%s FOR UPDATE',(saved['id'],)).fetchone()
            first=bool(prior['retired_at']) or not prior['labels'].get('replica_verified_at')
            c.execute("UPDATE resources SET available=true,retired_at=NULL,expires_at=CASE WHEN %s THEN CASE WHEN %s>0 THEN now()+%s*interval '1 day' ELSE NULL END ELSE expires_at END,labels=labels||%s,mapping_version=mapping_version+1 WHERE id=%s",(first,days,days,Jsonb({'owned_replica':True,'replica_task':str(task['id']),'replica_of':str(source['id']),'retention_days':days,'dynamic_mirror':bool(ctx.get('dynamic')),'replica_method':ctx.get('method','server'),'replica_verified_at':prior['labels'].get('replica_verified_at') or int(time.time())}),saved['id']))
            c.execute('DELETE FROM remote_delete_receipts WHERE resource_id=%s',(saved['id'],))
            if play_client:
                version=c.execute('SELECT mapping_version FROM resources WHERE id=%s',(saved['id'],)).fetchone()['mapping_version']
                prime_link(c,saved['id'],target_account,version,link,play_client)
        update(task,'cleaning',ctx);return
    if task['state']=='cleaning':
        if not ctx.get('verified') or not ctx.get('resource_id'):raise UpstreamError('副本缺少持久化校验凭证，保留暂存',permanent=True)
        if path.exists():
            p=local_path(path,[config.ROOT/'staging'/'replicas']);st=p.stat()
            if st.st_nlink!=1 or st.st_size!=source['size'] or time.time()-st.st_mtime<30:raise Deferred('副本暂存尚不满足安全清理条件',retry_after=30)
            ctx['cleanup_proof']={'size':st.st_size,'inode':st.st_ino,'mtime_ns':st.st_mtime_ns,'sha256':ctx['local_sha256'],'remote':remote,'resource_id':ctx['resource_id']}
            update(task,'cleaning',ctx)
            current=p.stat()
            if (current.st_ino,current.st_mtime_ns,current.st_size,current.st_nlink)!=(st.st_ino,st.st_mtime_ns,st.st_size,1):raise UpstreamError('副本暂存发生变化，已保留')
            p.unlink()
        update(task,'completed',ctx)
        db.audit('replica_complete','等价副本已校验并加入调度，独立暂存已清理，原媒体身份保留',task['id'])

def one():
    from .mirror_runtime import PRIORITY_SQL,playback_urgent
    with db.tx() as c:
        task=c.execute("SELECT * FROM replica_tasks WHERE state NOT IN ('completed','failed','expired') AND next_run<=now() AND (lease_until IS NULL OR lease_until<now()) ORDER BY "+PRIORITY_SQL+" DESC NULLS LAST,next_run FOR UPDATE SKIP LOCKED LIMIT 1").fetchone()
        if not task:return False
        c.execute("UPDATE replica_tasks SET lease_until=now()+interval '2 minutes' WHERE id=%s",(task['id'],))
    priority=[];stop=threading.Event()
    def heartbeat():
        while not stop.wait(25):
            with db.tx() as c:c.execute("UPDATE replica_tasks SET lease_until=now()+interval '2 minutes' WHERE id=%s",(task['id'],))
            if priority:
                with db.tx() as c:c.execute("UPDATE account_leases SET expires_at=now()+interval '2 minutes' WHERE id=ANY(%s) AND scope='mirror-priority'",(priority,))
    thread=threading.Thread(target=heartbeat,daemon=True);thread.start()
    from .mirror_runtime import active,urgent,phase
    token=active.set(task['context'].get('method') in ('cloud115','share115'))
    urgency=urgent.set(active.get() and playback_urgent(task['context']))
    try:
        if urgent.get():
            from .mirror_runtime import reserve_priority
            with db.tx() as c:origin=c.execute('SELECT connector_id FROM resources WHERE id=%s',(task['source_id'],)).fetchone()
            priority=reserve_priority(task,[task['target_id'],origin['connector_id'] if origin else None])
        started=time.monotonic()
        for _ in range(8):
            if task['state']=='verifying':
                with phase(task,'verify'):step(task)
            else:step(task)
            if not active.get() or time.monotonic()-started>12:break
            with db.tx() as c:
                task=c.execute('SELECT * FROM replica_tasks WHERE id=%s',(task['id'],)).fetchone()
                if not urgent.get() and c.execute("SELECT 1 FROM mirror_demands WHERE reason='playback_overflow' AND expires_at>now() LIMIT 1").fetchone():break
            if task['state'] in ('completed','failed','expired') or task['next_run'].timestamp()>time.time()+.1:break
    except Exception as e:
        if isinstance(e,httpx.ReadTimeout):e=Deferred('来源读取暂慢，已保存断点；稍后继续并优先让出播放',retry_after=2 if urgent.get() else 60)
        attempt=task['attempts']+(0 if isinstance(e,Deferred) else 1)
        # A confirmed receive is never submitted twice. Its subsequent GET /
        # Range verification can recover promptly from a transient read fault;
        # authentication and provider rate limits retain their normal backoff.
        quick=((task['state']=='verifying' and task['context'].get('cloud_received') or task['context'].get('method')=='share115' and task['context'].get('purpose')=='playback_pressure' and task['context'].get('directory_intent')) and attempt<=3
               and not getattr(e,'permanent',False) and getattr(e,'status',0) in (0,404,408,500,502,503,504)
               and isinstance(e,(UpstreamError,httpx.TransportError)) and not isinstance(e,Deferred))
        delay=max(1,e.retry_after) if isinstance(e,Deferred) else min(8,2**attempt) if quick else max(60,getattr(e,'retry_after',0),min(21600,30*2**min(attempt,9)))
        failed=getattr(e,'permanent',False) or attempt>=8
        history=list(task['context'].get('retry_history',[]))[-9:]
        history.append({'at':int(time.time()),'state':task['state'],'reason':redacted_error(e),'status':getattr(e,'status',0),'type':type(e).__name__,'delay':delay})
        with db.tx() as c:c.execute("UPDATE replica_tasks SET context=jsonb_set(context,'{retry_history}',%s::jsonb) WHERE id=%s",(Jsonb(history),task['id']))
        if failed:db.audit('replica_error',redacted_error(e),task['id'])
        with db.tx() as c:c.execute("UPDATE replica_tasks SET state=CASE WHEN %s THEN 'failed' ELSE state END,attempts=%s,error=%s,next_run=now()+%s*interval '1 second',updated_at=now() WHERE id=%s",(getattr(e,'permanent',False) or attempt>=8,attempt,redacted_error(e),delay,task['id']))
    finally:
        urgent.reset(urgency);active.reset(token);stop.set();thread.join(timeout=1)
        from .mirror_runtime import release_priority
        release_priority(priority)
        with db.tx() as c:c.execute('UPDATE replica_tasks SET lease_until=NULL WHERE id=%s',(task['id'],))
    return True

def plan_hot():
    cfg=policy()
    # The rotating planner owns popularity copies when enabled. Do not let
    # the legacy concurrent-viewer planner bypass its count/capacity limits.
    if cfg.get('hot_pool_enabled'):return
    if not cfg['auto_replicate']:return
    with db.tx() as c:
        hot=c.execute("SELECT item_id,media_source_id,count(DISTINCT viewer) AS n FROM playback_leases WHERE state='playing' AND expires_at>now() GROUP BY item_id,media_source_id HAVING count(DISTINCT viewer)>=%s ORDER BY n DESC LIMIT 10",(int(cfg['hot_threshold']),)).fetchall()
    for item in hot:
        with db.tx() as c:
            resources=c.execute("SELECT * FROM resources WHERE emby_item_id=%s AND emby_source_id=%s AND available AND retired_at IS NULL AND verified_at IS NOT NULL AND (expires_at IS NULL OR expires_at>now()) ORDER BY coalesce((labels->>'owned_replica')::boolean,false),mapping_version DESC",(item['item_id'],item['media_source_id'])).fetchall()
        if not resources:continue
        source=resources[0];existing={str(x['connector_id']) for x in resources if x['emby_source_id']==source['emby_source_id']}
        if len(existing)>=int(cfg['max_replicas']):continue
        from . import dynamic_mirrors
        accounts=db.connectors('openlist');origin=next((a for a in accounts if a['id']==source['connector_id']),None)
        if not origin:continue
        targets=dynamic_mirrors.targets(source|{'config':origin['config']},accounts,cfg)
        for target in targets:
            if not (dynamic_mirrors.native(origin,target) and source['provider_hash']) and not cfg['allow_server_copy']:continue
            try:enqueue(source['id'],target['id'],int(cfg['hot_retention_days']))
            except HTTPException as e:db.audit('replica_budget',str(e.detail),source['id'])
            break

class Policy(BaseModel):
    primary_delete_cascade:bool=False
    primary_check_seconds:int=Field(default=120,ge=60,le=3600)
    spillover_wait_seconds:int=Field(default=0,ge=0,le=18)
    hot_pool_enabled:bool|None=None
    hot_pool_limit:int=Field(default=20,ge=1,le=200)
    hot_pool_budget_gb:int=Field(default=500,ge=1,le=100000)
    hot_pool_window_days:int=Field(default=7,ge=1,le=30)
    baseline_enabled:bool|None=None
    warm_on_play:bool=False
    cloud_copy_method:Literal['auto','share','rapid']='auto'
    cloud_share_protocol:Literal['web','app']='web'
    redirect_only:bool=False
    dynamic_enabled:bool=False
    pressure_ratio:float=Field(default=.8,ge=.25,le=1)
    auto_targets:bool=True
    allow_server_copy:bool=False
    retention_days:int=Field(default=3,ge=1,le=3650)
    hot_retention_days:int|None=Field(default=None,ge=1,le=3650)
    cold_retention_days:int|None=Field(default=None,ge=1,le=3650)
    min_free_gb:int=Field(default=20,ge=0,le=100000)
    mirror_budget_gb:int=Field(default=2000,ge=1,le=1000000)
    auto_replicate:bool=False
    hot_threshold:int=Field(default=2,ge=2,le=100)
    max_replicas:int=Field(default=3,ge=1,le=10)
    target_accounts:list[uuid.UUID]=Field(default_factory=list,max_length=30)
    daily_budget_gb:int=Field(default=5000,ge=1,le=1000000)
    copy_limit_kib:int=Field(default=4096,ge=128,le=1048576)

class Copy(BaseModel):
    target_id:uuid.UUID
    retention_days:int=Field(default=0,ge=0,le=3650)

def install(app,admin):
    from . import mirror_coverage
    mirror_coverage.install(app,admin)
    @app.get('/api/replicas',dependencies=[Depends(admin)])
    def tasks():
        with db.tx() as c:return {'policy':policy(),'items':c.execute("SELECT t.id,t.state,t.error,t.attempts,t.updated_at,r.path,r.size,c.name AS target,t.context->>'retention_days' AS retention_days,t.context->>'method' AS method,t.context->>'dynamic' AS dynamic,t.context->>'purpose' AS purpose,t.context->'timings' AS timings,copy.expires_at,copy.retired_at FROM replica_tasks t JOIN resources r ON r.id=t.source_id JOIN connectors c ON c.id=t.target_id LEFT JOIN resources copy ON copy.id::text=t.context->>'resource_id' ORDER BY t.updated_at DESC LIMIT 50").fetchall()}
    @app.put('/api/gateway/policy',dependencies=[Depends(admin)])
    def save_policy(body:Policy):
        value=body.model_dump();value['target_accounts']=[str(x) for x in body.target_accounts]
        if value['baseline_enabled'] is None:value['baseline_enabled']=policy()['baseline_enabled']
        if value['hot_pool_enabled'] is None:value['hot_pool_enabled']=policy()['hot_pool_enabled']
        for k in ('hot_retention_days','cold_retention_days'):
            if value[k] is None:value[k]=body.retention_days
        db.save_setting('gateway_policy',DEFAULT|value);db.audit('gateway_config','热门等价副本策略与容量、速率预算已保存')
        return {'ok':True}
    @app.post('/api/resources/{rid}/replicate',dependencies=[Depends(admin)])
    def replicate(rid:uuid.UUID,body:Copy):return enqueue(rid,body.target_id,body.retention_days)


def plan_job(job):
    for target in job['policy'].get('secondary_accounts',[]):
        if not target.get('account_id'):continue
        for entry in job['context'].get('files',[]):
            if entry.get('id') and entry.get('connector_id') and entry['connector_id']!=target['account_id']:
                enqueue(uuid.UUID(entry['id']),uuid.UUID(target['account_id']),int(target.get('retention_days',0)))


def expire_one():
    """Only delete task-owned temporary replicas, never primary/user files."""
    with db.tx() as c:
        if not c.execute('SELECT pg_try_advisory_xact_lock(67922114) AS ok').fetchone()['ok']:return False
        row=c.execute("SELECT r.*,t.source_id,t.id AS task_id FROM resources r JOIN replica_tasks t ON t.context->>'resource_id'=r.id::text WHERE r.expires_at<now() AND r.retired_at IS NULL AND r.labels->>'owned_replica'='true' AND t.state='completed' AND t.next_run<=now() AND (t.lease_until IS NULL OR t.lease_until<now()) ORDER BY r.expires_at FOR UPDATE OF r,t SKIP LOCKED LIMIT 1").fetchone()
        if not row:return False
        c.execute("UPDATE replica_tasks SET lease_until=now()+interval '5 minutes',next_run=now()+interval '1 minute' WHERE id=%s",(row['task_id'],))
    try:return _expire_claim(row)
    except Exception as e:
        with db.tx() as c:
            c.execute("UPDATE replica_tasks SET next_run=now()+interval '5 minutes',error=%s WHERE id=%s",(redacted_error(e),row['task_id']))
            c.execute('UPDATE remote_delete_receipts SET attempts=attempts+1,error=%s WHERE resource_id=%s',(redacted_error(e),row['id']))
        return True
    finally:
        with db.tx() as c:c.execute('UPDATE replica_tasks SET lease_until=NULL WHERE id=%s',(row['task_id'],))

def _expire_claim(row):
    # Provider calls acquire their own account-slot transaction. Never make
    # network requests while holding connector/resource locks: that self-blocks
    # the secondary account and can stall other cloud operations.
    if not row['expires_at'] or time.time()-row['expires_at'].timestamp()<600:return False
    with db.tx() as c:
        source=c.execute('SELECT * FROM resources WHERE id=%s AND available AND verified_at IS NOT NULL AND retired_at IS NULL',(row['source_id'],)).fetchone()
        task=c.execute('SELECT * FROM replica_tasks WHERE id=%s AND source_id=%s AND target_id=%s',(row['task_id'],row['source_id'],row['connector_id'])).fetchone()
        prior=c.execute('SELECT * FROM remote_delete_receipts WHERE resource_id=%s',(row['id'],)).fetchone()
        active=c.execute('SELECT 1 FROM playback_leases WHERE item_id=%s AND connector_id=%s AND expires_at>now() LIMIT 1',(row['emby_item_id'],row['connector_id'])).fetchone()
    if active:return False
    if not source or source['emby_item_id']!=row['emby_item_id'] or source['emby_source_id']!=row['emby_source_id']:return False
    accounts={x['id']:x for x in db.connectors('openlist')}
    if row['connector_id'] not in accounts or source['connector_id'] not in accounts:return False
    remote=OpenList(accounts[row['connector_id']]);primary=OpenList(accounts[source['connector_id']])
    if not task or task['context'].get('resource_id')!=str(row['id']):raise UpstreamError('副本任务与资源所有权不一致，未清理',permanent=True)
    from .mirror_directories import folder as owned_folder
    root=owned_folder(task,accounts[row['connector_id']])+'/'
    if not row['path'].startswith(root) or '/' in row['path'][len(root):] or row['connector_id']==source['connector_id']:raise UpstreamError('副本清理路径未通过所有权核验',permanent=True)
    if int(primary.stat(source['path']).get('size',-1))!=source['size']:return False
    if not prior and int(remote.stat(row['path']).get('size',-1))!=row['size']:return False
    with db.tx() as c:
        # Same order as reserve(): account then resource. A stale candidate
        # cannot acquire a new playback slot after this transaction retires it.
        c.execute('SELECT id FROM connectors WHERE id=%s FOR UPDATE',(row['connector_id'],))
        account=c.execute('SELECT config,enabled FROM connectors WHERE id=%s',(row['connector_id'],)).fetchone()
        if not account or not account['enabled'] or account['config'].get('deleting') or account['config'].get('root')!=accounts[row['connector_id']]['config']['root']:return False
        current=c.execute('SELECT * FROM resources WHERE id=%s FOR UPDATE',(row['id'],)).fetchone()
        if not current or current['retired_at'] or not current['expires_at'] or current['expires_at'].timestamp()>time.time():return False
        if not current['labels'].get('owned_replica'):return False
        if any(current[k]!=row[k] for k in ('path','size','connector_id','emby_item_id','emby_source_id')):return False
        current_source=c.execute('SELECT * FROM resources WHERE id=%s AND available AND verified_at IS NOT NULL AND retired_at IS NULL',(row['source_id'],)).fetchone()
        if not current_source or any(current_source[k]!=source[k] for k in ('path','size','connector_id','emby_item_id','emby_source_id')):return False
        active=c.execute('SELECT 1 FROM playback_leases WHERE item_id=%s AND connector_id=%s AND expires_at>now() LIMIT 1',(row['emby_item_id'],row['connector_id'])).fetchone()
        if active or time.time()-row['expires_at'].timestamp()<600:return False
        proof={'path':row['path'],'size':row['size'],'primary_id':str(source['id']),'task_id':str(row['task_id'])}
        prior=c.execute('SELECT * FROM remote_delete_receipts WHERE resource_id=%s',(row['id'],)).fetchone()
        if not prior:
            c.execute('INSERT INTO remote_delete_receipts(resource_id,proof) VALUES(%s,%s)',(row['id'],Jsonb(proof)))
        c.execute('UPDATE resources SET available=false,mapping_version=mapping_version+1 WHERE id=%s',(row['id'],))
        c.execute('DELETE FROM link_cache WHERE connector_id=%s',(row['connector_id'],))
    try:
        try:info=remote.stat(row['path'])
        except UpstreamError as e:
            if e.status==404:info=None
            elif not e.permanent:
                parent,name=row['path'].rsplit('/',1)
                listing=remote.call('list',{'path':parent,'page':1,'per_page':100,'refresh':True}) or {}
                entries=listing.get('content') or []
                if not isinstance(entries,list) or type(listing.get('total')) is not int or listing['total']!=len(entries) or any(x.get('name')==name for x in entries):raise e
                info=None
            else:raise
        if info is not None:
            if int(info.get('size',-1))!=row['size']:raise UpstreamError('副本大小已变更，停止自动删除',permanent=True)
            remote.call('remove',{'dir':row['path'].rsplit('/',1)[0],'names':[row['path'].rsplit('/',1)[1]]})
        with db.tx() as c:
            c.execute('UPDATE resources SET retired_at=now(),mapping_version=mapping_version+1 WHERE id=%s',(row['id'],))
            c.execute("UPDATE remote_delete_receipts SET state='deleted',completed_at=now(),error='' WHERE resource_id=%s",(row['id'],))
            c.execute("UPDATE replica_tasks SET state='expired' WHERE id=%s",(row['task_id'],))
            db.audit('replica_expired','限时副本已删除并退出调度，主盘文件与观看身份保留',row['id'],conn=c)
    except Exception as e:
        raise
    return True
