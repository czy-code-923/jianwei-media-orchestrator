"""Error-triggered, bounded repair. Never recursively scan or delete cloud media."""
import posixpath,re,time,uuid,threading
from pathlib import Path
from psycopg.types.json import Jsonb
from . import db,config
from .adapters import OpenList,UpstreamError,Deferred,CloudObjectMissing
from .security import cloud_path,local_path,redacted_error


def enqueue(resource,conn=None,cooldown=300):
    def save(c):
        observed=c.execute('SELECT path,mapping_version FROM resources WHERE id=%s',(resource['id'],)).fetchone()
        if not observed:return None
        stamp={'observed_path':observed['path'],'observed_version':observed['mapping_version']}
        return c.execute("""INSERT INTO resource_repairs(resource_id,context) VALUES(%s,%s)
          ON CONFLICT(resource_id) DO UPDATE SET state='queued',context=excluded.context,attempts=0,error='',next_run=now()
          WHERE resource_repairs.state IN ('completed','missing','review') AND
            (resource_repairs.updated_at<now()-%s*interval '1 second' OR resource_repairs.context->'observed_version' IS DISTINCT FROM excluded.context->'observed_version'
             OR resource_repairs.context->>'observed_path' IS DISTINCT FROM excluded.context->>'observed_path')
          RETURNING resource_id""",(resource['id'],Jsonb(stamp),cooldown)).fetchone()
    if conn:return bool(save(conn))
    with db.tx() as c:return bool(save(c))


def seed_missing():
    """One startup DB-only catch-up for recent playback-detected missing items."""
    with db.tx() as c:
        rows=c.execute("""SELECT id FROM resources WHERE NOT available AND missing_since>now()-interval '1 day'
          AND retired_at IS NULL AND emby_item_id<>'' AND connector_id IS NOT NULL
          AND NOT EXISTS(SELECT 1 FROM resource_repairs q WHERE q.resource_id=resources.id)
          ORDER BY missing_since DESC LIMIT 20""").fetchall()
        for row in rows:enqueue(row,conn=c)
    return len(rows)


def checkpoint(task,**patch):
    task['context'].update(patch)
    with db.tx() as c:c.execute('UPDATE resource_repairs SET context=%s WHERE resource_id=%s',(Jsonb(task['context']),task['resource_id']))


def matches(resource,info):
    from .reconcile import fingerprint
    fid,sha=fingerprint(info)
    return not info.get('is_dir') and int(info.get('size',-1))==resource['size'] and bool(
        resource['provider_hash'] and sha==resource['provider_hash'] or
        resource['provider_file_id'] and fid==resource['provider_file_id'] and not (resource['provider_hash'] and sha and sha!=resource['provider_hash']))


def native_path(account,data,name,root_id):
    crumbs=data.get('path')
    if not isinstance(crumbs,list) or len(crumbs)>32:raise UpstreamError('未返回有效目录路径，等待人工定位',permanent=True)
    ids=[str(x.get('cid','')) for x in crumbs]
    if root_id not in ids:raise UpstreamError('文件已移出此账号挂载根目录，未扩大访问范围',permanent=True)
    parts=[str(x.get('name','')) for x in crumbs[ids.index(root_id)+1:]]+[name]
    if any(not p or '/' in p or '\\' in p or p in ('.','..') for p in parts):raise UpstreamError('供应商目录名称无效',permanent=True)
    return cloud_path(account['config']['root'].rstrip('/')+'/'+('/'.join(parts)),account['config']['root'])


def locate_native(task,resource,account):
    from .feeds import Share115
    provider=Share115(account);root_id=str(provider.addition.get('root_folder_id') or '0');ctx=task['context']
    if 'candidate' in ctx and time.time()-float(ctx.get('lookup_checked_at',0))>120:
        # Old queued repairs may carry a pre-delete location forever. A bounded
        # ID recheck replaces that checkpoint; errors still do not imply delete.
        for key in ('candidate','target','refreshed','provider_deleted','lookup_complete'):
            ctx.pop(key,None)
        checkpoint(task)
    if 'candidate' not in ctx:
        found=[];complete=False
        fid=resource['provider_file_id']
        if fid.isdigit():
            # Stable provider identity also survives a rename. Authentication
            # failures are not evidence of deletion and are never suppressed.
            try:response=provider.request('GET','/files/get_info',params={'file_id':fid})
            except UpstreamError as error:
                if error.status not in (70005,231011,50003,50015):raise
                response={'data':[]}
            found=response.get('data');complete=True
        else:
            # Provider-side indexed search, ONE page. It is not fs/search or a
            # directory traversal. Fuzzy server results are verified locally.
            response=provider.request('GET','/files/search',params={'aid':1,'cid':root_id,'format':'json','offset':0,'limit':20,'search_value':resource.get('provider_hash') or posixpath.basename(resource['path']),'type':4,'count_folders':1})
            found=response.get('data');count=response.get('count')
            complete=isinstance(count,(int,str)) and str(count).isdigit() and int(count)<=20
        if not isinstance(found,list):raise UpstreamError('文件定位没有返回有效结果，未撤下媒体')
        valid=[]
        for value in found:
            # 115 returns recycle-bin objects from get_info with aid=120.
            # Their old file IDs/pickcodes are not active cloud media.
            if str(value.get('aid','1'))=='120':
                if fid.isdigit() and str(value.get('fid',''))==fid:checkpoint(task,provider_deleted=True)
                continue
            info={'id':str(value.get('fid') or ''),'name':value.get('n',''),'size':value.get('s',-1),'sha1':value.get('sha',''),'is_dir':not bool(value.get('fid')),'cid':str(value.get('cid',''))}
            if matches(resource,info):valid.append(info)
        if len(valid)>1:raise UpstreamError('存在多个等价位置，请在资源详情选择目标，未猜测路径',permanent=True)
        checkpoint(task,candidate=valid[0] if valid else None,lookup_complete=complete,lookup_checked_at=time.time())
    candidate=ctx['candidate']
    if not candidate:return None
    if not candidate['cid'].isdigit():raise UpstreamError('文件缺少有效父目录编号，未修改映射',permanent=True)
    if not ctx.get('target'):
        data=provider.request('GET','/files',params={'aid':1,'cid':candidate['cid'],'offset':0,'limit':1,'show_dir':1,'format':'json'})
        checkpoint(task,target=native_path(account,data,candidate['name'],root_id))
    return ctx['target']


def refresh_parent(task,cloud,path):
    parent=posixpath.dirname(path);key='repair-dir:'+str(cloud.row['id'])+':'+parent
    # Coalesce users clicking the same missing directory. This gate is only a
    # refresh budget, never a proof that a different request completed a list.
    with db.tx() as c:
        gate=c.execute("""INSERT INTO operation_leases(key,owner,expires_at) VALUES(%s,'repair',now()+interval '60 seconds')
          ON CONFLICT(key) DO UPDATE SET expires_at=excluded.expires_at WHERE operation_leases.expires_at<now() RETURNING key""",(key,)).fetchone()
    if not gate:raise Deferred('同目录刚完成或正在核对，合并请求等待缓存更新',retry_after=60)
    result=cloud.call('list',{'path':cloud.path(parent),'password':cloud.secret.get('path_password',''),'page':1,'per_page':100,'refresh':True})
    if isinstance(result,dict) and result.get('content') is None and type(result.get('total')) is int and result['total']==0:
        result=result|{'content':[]}
    if not isinstance(result,dict) or not isinstance(result.get('content'),list):raise UpstreamError('目录快照无效，未撤下媒体')
    checkpoint(task,refreshed=path)
    return result


def relocate_mapping(source,target):
    """Copy-verify-unlink works across the separate SSD library/data mounts."""
    from .media import atomic_write
    content=source.read_bytes()
    if len(content)>65536:raise UpstreamError('STRM大小异常，未处理',permanent=True)
    if target.exists() and target.read_bytes()!=content:raise UpstreamError('映射目标内容冲突，未覆盖',permanent=True)
    target.parent.mkdir(parents=True,exist_ok=True)
    if not target.exists():atomic_write(target,content)
    if target.read_bytes()!=content or source.read_bytes()!=content:raise UpstreamError('映射复制期间内容变化，保留两侧等待核对',permanent=True)
    source.unlink()


def hide_mapping(task,resource):
    """Reversibly remove only the dead STRM; keep its NFO and SSD artwork."""
    mapping=resource['labels'].get('library_path')
    if not mapping:return
    path=local_path(mapping,[config.ROOT/'library'],exists=False)
    if path.suffix.lower()!='.strm':raise UpstreamError('不处理真实本地媒体文件',permanent=True)
    with db.tx() as c:
        fresh=c.execute('SELECT * FROM resources WHERE id=%s FOR UPDATE',(resource['id'],)).fetchone()
        if not fresh or fresh['available'] or fresh['path']!=resource['path'] or fresh['retired_at']:raise Deferred('资源状态已变，未撤下映射',retry_after=30)
        healthy=c.execute("SELECT 1 FROM resources WHERE id<>%s AND available AND retired_at IS NULL AND (expires_at IS NULL OR expires_at>now()) AND (labels->>'library_path'=%s OR (emby_item_id=%s AND emby_source_id=%s AND emby_item_id<>'')) LIMIT 1",(resource['id'],mapping,resource['emby_item_id'],resource['emby_source_id'])).fetchone()
        if healthy:return
        destination=config.ROOT/'quarantine'/'mappings'/str(resource['id'])/path.name
        destination=local_path(destination,[config.ROOT/'quarantine'],exists=False)
        c.execute('UPDATE resources SET labels=labels||%s WHERE id=%s',(Jsonb({'mapping_quarantine':str(destination)}),resource['id']))
        if path.is_file():
            local_path(path,[config.ROOT/'library']);destination.parent.mkdir(parents=True,exist_ok=True)
            if destination.exists() and destination.read_bytes()!=path.read_bytes():raise UpstreamError('映射隔离目录冲突，未覆盖',permanent=True)
            relocate_mapping(path,destination)
    notify(path,'Deleted')


def notify(path,kind):
    from .adapters import Emby
    accounts=db.connectors('emby')
    if accounts:
        remote=str(path).replace(str(config.ROOT/'library'),'/media/jianwei')
        emby=Emby(accounts[0])
        emby.api('POST','/Library/Media/Updated',json={'Updates':[{'Path':remote,'UpdateType':kind}]})
        with db.tx() as c:
            rows=c.execute("SELECT id,emby_item_id,labels->>'mapping_parent_id' AS parent FROM resources WHERE labels->>'library_path'=%s AND retired_at IS NULL LIMIT 20",(str(path),)).fetchall()
        ids=[r['emby_item_id'] for r in rows if r['emby_item_id']]
        parents={r['parent'] for r in rows if r['parent']}
        if ids:
            items=emby.api('GET','/Items',params={'Ids':','.join(ids),'Fields':'Path','Limit':20}).json().get('Items',[])
            for item in items:
                # Never escalate a missing movie to its whole library. Known
                # episode parents are bounded SSD season directories only.
                if item.get('Type')=='Episode' and item.get('Path')==remote and item.get('SeasonId'):
                    parent=str(item['SeasonId']);parents.add(parent)
                    with db.tx() as c:c.execute('UPDATE resources SET labels=labels||%s WHERE id=ANY(%s)',(Jsonb({'mapping_parent_id':parent}),[r['id'] for r in rows]))
        for parent in parents:
            if not re.fullmatch(r'[A-Za-z0-9_-]{1,100}',parent):continue
            with db.tx() as c:
                gate=c.execute("""INSERT INTO operation_leases(key,owner,expires_at) VALUES(%s,'repair',now()+interval '60 seconds')
                  ON CONFLICT(key) DO UPDATE SET expires_at=excluded.expires_at WHERE operation_leases.expires_at<now() RETURNING key""",('native-season-check:'+parent,)).fetchone()
            if not gate:raise Deferred('对应季目录刚完成或正在校验，合并后稍后确认',retry_after=15)
            emby.api('POST','/Items/'+parent+'/Refresh',params={'Recursive':'true','MetadataRefreshMode':'ValidationOnly','ImageRefreshMode':'ValidationOnly','ReplaceAllMetadata':'false','ReplaceAllImages':'false'})


def restore_mapping(resource):
    saved=resource['labels'].get('mapping_quarantine');mapping=resource['labels'].get('library_path')
    if not saved or not mapping:return
    source=local_path(saved,[config.ROOT/'quarantine'],exists=False);target=local_path(mapping,[config.ROOT/'library'],exists=False)
    if source.is_file():
        local_path(source,[config.ROOT/'quarantine'])
        if target.exists() and target.read_bytes()!=source.read_bytes():raise UpstreamError('原映射位置已被占用，请人工核对',permanent=True)
        relocate_mapping(source,target)
    if not target.is_file():raise UpstreamError('隔离映射丢失，请重新入库恢复',permanent=True)
    notify(target,'Created')
    with db.tx() as c:c.execute("UPDATE resources SET labels=labels-'mapping_quarantine' WHERE id=%s",(resource['id'],))


def perform(task,resource,account):
    ctx=task['context']
    if ctx.get('applied'):
        restore_mapping(resource);return 'completed'
    if ctx.get('absence'):
        with db.tx() as c:
            c.execute("UPDATE resources SET available=false,missing_since=coalesce(missing_since,now()),mapping_version=mapping_version+1 WHERE id=%s AND path=%s AND available AND retired_at IS NULL",(resource['id'],resource['path']))
        from . import primary_lifecycle
        primary_lifecycle.confirmed_missing(resource)
        hide_mapping(task,resource);return 'missing'
    cloud=OpenList(account)
    native=account['config'].get('driver')=='115 Cloud'
    if native:target=locate_native(task,resource,account)
    else:
        # Other providers use our local index plus ONE known parent refresh;
        # no unsupported global provider search is implied.
        with db.tx() as c:
            copies=c.execute("SELECT path FROM resources WHERE connector_id=%s AND id<>%s AND size=%s AND provider_hash=%s AND %s<>'' AND available AND retired_at IS NULL LIMIT 2",(account['id'],resource['id'],resource['size'],resource['provider_hash'],resource['provider_hash'])).fetchall()
        target=copies[0]['path'] if len(copies)==1 else resource['path']
    path=target or resource['path']
    if ctx.get('provider_deleted'):
        checkpoint(task,absence=True)
        with db.tx() as c:
            c.execute("UPDATE resources SET available=false,missing_since=coalesce(missing_since,now()),mapping_version=mapping_version+1 WHERE id=%s AND path=%s",(resource['id'],resource['path']))
        from . import primary_lifecycle
        primary_lifecycle.confirmed_missing(resource)
        hide_mapping(task,resource);return 'missing'
    listing=None
    if ctx.get('refreshed')!=path:
        try:listing=refresh_parent(task,cloud,path)
        except CloudObjectMissing:
            if target and (target!=resource['path'] or native and ctx.get('candidate')):raise
            checkpoint(task,refreshed=path,parent_missing=True)
            listing={'total':0,'content':[]}
    entries=(listing or {}).get('content',[])
    absent_snapshot=listing is not None and type(listing.get('total')) is int and listing['total']==len(entries) and not any(x.get('name')==posixpath.basename(path) for x in entries)
    # OpenList may retain object metadata separately from directory listings.
    # A fresh complete absence snapshot wins over an old cached fs/get result.
    if absent_snapshot:info=None
    else:
        try:info=cloud.stat(path)
        except CloudObjectMissing:info=None
    if info and (target or matches(resource,info)):
        if not matches(resource,info):raise UpstreamError('新路径文件大小或强散列不符，未更新映射',permanent=True)
        from .reconcile import fingerprint
        fid,sha=fingerprint(info)
        if native and ctx.get('candidate'):fid=ctx['candidate']['id'];sha=sha or ctx['candidate']['sha1'].lower()
        with db.tx() as c:
            fresh=c.execute('SELECT * FROM resources WHERE id=%s FOR UPDATE',(resource['id'],)).fetchone()
            if not fresh or fresh['path']!=resource['path'] or fresh['retired_at'] or fresh['size']!=resource['size'] or fresh['provider_hash']!=resource['provider_hash']:raise Deferred('资源已被其他操作更新，重新核对',retry_after=60)
            duplicate=c.execute('SELECT * FROM resources WHERE connector_id=%s AND path=%s AND id<>%s',(account['id'],path,resource['id'])).fetchone()
            if duplicate:
                busy=c.execute("SELECT 1 FROM jobs WHERE state NOT IN ('completed','cancelled','failed') AND context::text LIKE %s LIMIT 1",('%'+str(duplicate['id'])+'%',)).fetchone()
                if duplicate['emby_item_id'] or busy or not matches(resource,{'size':duplicate['size'],'id':duplicate['provider_file_id'],'sha1':duplicate['provider_hash']}):raise UpstreamError('新路径已有独立资源或任务，需人工归并',permanent=True)
                c.execute('DELETE FROM resources WHERE id=%s',(duplicate['id'],))
            c.execute("UPDATE resources SET path=%s,available=true,missing_since=NULL,provider_file_id=%s,provider_hash=%s,verified_at=now(),last_seen_at=now(),updated_at=now(),mapping_version=mapping_version+1,labels=labels||%s WHERE id=%s",(path,fid,sha,Jsonb({'path_repair':'restored','previous_path':resource['path']}),resource['id']))
            c.execute('DELETE FROM link_cache WHERE connector_id=%s',(account['id'],))
            db.audit('path_restored','按稳定文件编号或强散列定向恢复路径，保留原STRM和原生媒体身份',resource['id'],conn=c)
        checkpoint(task,applied=True)
        restore_mapping(resource)
        return 'completed'
    if info:raise UpstreamError('旧路径已被其他文件占用，请人工核对',permanent=True)
    # A failed/malformed/partial listing cannot prove absence. If a native
    # candidate exists its visibility is still pending; never hide on that race.
    if target and native:raise Deferred('已找到移动文件，等待目标目录缓存更新',retry_after=60)
    if not ctx.get('absence'):
        if listing is None:listing=refresh_parent(task,cloud,path)
        entries=listing.get('content',[])
        if type(listing.get('total')) is not int or listing['total']!=len(entries) or any(e.get('name')==posixpath.basename(path) for e in entries):raise UpstreamError('目录快照不完整或仍有同名项，保留待人工定位',permanent=True)
        checkpoint(task,absence=True)
    with db.tx() as c:
        changed=c.execute("UPDATE resources SET available=false,missing_since=coalesce(missing_since,now()),updated_at=now(),mapping_version=mapping_version+1,labels=labels||%s WHERE id=%s AND path=%s AND retired_at IS NULL RETURNING id",(Jsonb({'path_repair':'missing'}),resource['id'],resource['path'])).fetchone()
        if not changed:raise Deferred('资源已变更，稍后重新核对',retry_after=60)
        c.execute('DELETE FROM link_cache WHERE connector_id=%s',(account['id'],))
    from . import primary_lifecycle
    primary_lifecycle.confirmed_missing(resource)
    hide_mapping(task,resource)
    return 'missing'


def one():
    from .background_budget import busy
    if busy():return False
    with db.tx() as c:
        task=c.execute("SELECT * FROM resource_repairs WHERE state='queued' AND next_run<=now() AND (lease_until IS NULL OR lease_until<now()) ORDER BY next_run FOR UPDATE SKIP LOCKED LIMIT 1").fetchone()
        if not task:return False
        c.execute("UPDATE resource_repairs SET lease_until=now()+interval '3 minutes' WHERE resource_id=%s",(task['resource_id'],))
        resource=c.execute('SELECT * FROM resources WHERE id=%s AND retired_at IS NULL',(task['resource_id'],)).fetchone()
    stop=threading.Event()
    def heartbeat():
        while not stop.wait(25):
            try:
                with db.tx() as c:c.execute("UPDATE resource_repairs SET lease_until=now()+interval '3 minutes' WHERE resource_id=%s AND state='queued'",(task['resource_id'],))
            except Exception:pass
    keeper=threading.Thread(target=heartbeat,daemon=True);keeper.start()
    try:
        if not resource:state='completed'
        else:
            account=next((x for x in db.connectors('openlist') if x['id']==resource['connector_id']),None)
            if not account:raise Deferred('目标账号未启用，等待恢复',retry_after=600)
            from .task_priority import operation
            with operation():state=perform(task,resource,account)
        with db.tx() as c:
            c.execute("UPDATE resource_repairs SET state=%s,error='',lease_until=NULL,updated_at=now() WHERE resource_id=%s",(state,task['resource_id']))
            if state=='missing':db.audit('path_missing_hidden','原路径已确认缺失，已撤下无健康副本的STRM；保留可恢复资料，不删除网盘文件',task['resource_id'],conn=c)
    except Exception as error:
        deferred=isinstance(error,Deferred);attempt=task['attempts']+(not deferred)
        delay=max(10,getattr(error,'retry_after',0),0 if deferred else min(21600,60*2**min(attempt,8)))
        state='review' if getattr(error,'permanent',False) or attempt>=8 else 'queued'
        with db.tx() as c:
            c.execute('UPDATE resource_repairs SET state=%s,error=%s,attempts=%s,lease_until=NULL,next_run=now()+%s*interval \'1 second\',updated_at=now() WHERE resource_id=%s',(state,redacted_error(error),attempt,delay,task['resource_id']))
            if state=='review':db.audit('path_repair_review',redacted_error(error),task['resource_id'],conn=c)
    finally:
        stop.set();keeper.join(timeout=1)
    return True
