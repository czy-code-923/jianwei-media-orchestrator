"""115 hash-based rapid upload: at most 1 MiB challenge proof, no full upload."""
import json,posixpath,re,time
import httpx
import uuid
from contextlib import contextmanager
from . import db,replicas
from .feeds import Share115
from .adapters import OpenList,UpstreamError,Deferred
from .security import seal,unseal,safe_name,cloud_path
from .mirror_runtime import timed


def checkpoint(task,ctx,**patch):
    from .mirror_runtime import record_lock
    with record_lock:
        ctx.update(patch);replicas.update(task,'cloud_copying',ctx,0)


def file_info(source,account,verify_path=True,details=False,priority=False):
    api=Share115(account,priority=True) if priority else Share115(account)
    if source['provider_file_id'].isdigit():values=api.request('GET','/files/get_info',params={'file_id':source['provider_file_id']}).get('data')
    else:values=api.request('GET','/files/search',params={'aid':1,'cid':api.addition.get('root_folder_id') or '0','format':'json','offset':0,'limit':20,'search_value':source.get('provider_hash') or posixpath.basename(source['path']),'type':4}).get('data')
    if not isinstance(values,list):raise UpstreamError('云端副本来源索引尚未就绪')
    if not values and source['provider_file_id'].isdigit():
        from .adapters import CloudObjectMissing
        raise CloudObjectMissing()
    values=[v for v in values if str(v.get('fid','')).isdigit() and v.get('n')==posixpath.basename(source['path']) and int(v.get('s',-1))==source['size'] and source['provider_hash'] and str(v.get('sha','')).lower()==source['provider_hash'].lower()]
    # Provider search can repeat the same ID, or return identical files from
    # several folders. Neither proves that the configured source is ambiguous.
    values=list({str(v['fid']):v for v in values}.values())
    identity=source['provider_file_id']
    if len(values)>1 and identity:
        exact=[v for v in values if identity in [str(v.get(k,'')) for k in ('fid','pc','pick_code','pickcode')]]
        if len(exact)==1:values=exact
    path_proven=False
    if 1<len(values)<=4:
        from .path_repair import native_path
        root=str(api.addition.get('root_folder_id') or '0');parents={};exact=[]
        for value in values:
            cid=str(value.get('cid',''))
            if not cid.isdigit():continue
            if cid not in parents:parents[cid]=api.request('GET','/files',params={'aid':1,'cid':cid,'offset':0,'limit':1,'format':'json'})
            listing=parents[cid]
            # A search hit outside a restricted mount is never a candidate.
            if isinstance(listing.get('path'),list) and root not in [str(v.get('cid','')) for v in listing['path']]:continue
            if native_path(account,listing,value['n'],root)==source['path']:exact.append(value)
        values=exact;path_proven=len(values)==1
    def mismatch(message):
        if priority:
            from .adapters import CloudObjectMissing
            raise CloudObjectMissing()
        raise UpstreamError(message,permanent=True)
    if len(values)!=1:mismatch('云端副本来源缺少唯一强散列证明，未创建分享或复制')
    value=values[0]
    if str(value.get('aid','1')) not in ('1',''):mismatch('副本来源已移出正常文件区，等待删除或路径核对')
    # A stable ID plus exact hash/size/name proves the source. A whole-account
    # mount has no narrower path boundary to traverse again. Restricted mounts
    # still verify the returned parent path before sharing any file.
    if verify_path and not path_proven and str(api.addition.get('root_folder_id') or '0')!='0':
        listing=api.request('GET','/files',params={'aid':1,'cid':value['cid'],'offset':0,'limit':1,'format':'json'})
        from .path_repair import native_path
        if native_path(account,listing,value['n'],str(api.addition.get('root_folder_id') or '0'))!=source['path']:mismatch('来源文件已移动，等待原映射修复；未跨目录猜测')
    if source.get('id') and not source['provider_file_id'].isdigit():
        with db.tx() as c:
            c.execute('UPDATE resources SET provider_file_id=%s WHERE id=%s AND path=%s AND size=%s AND provider_hash=%s AND provider_file_id=%s',
                      (str(value['fid']),source['id'],source['path'],source['size'],source['provider_hash'],source['provider_file_id']))
    return (api,str(value['fid']),value) if details else (api,str(value['fid']))


def directory(api,parent,name):
    data=api.request('GET','/files',params={'aid':1,'cid':parent,'offset':0,'limit':100,'show_dir':1,'format':'json'})
    values=data.get('data')
    if not isinstance(values,list):raise UpstreamError('目标目录未返回完整信息')
    found=[v for v in values if not v.get('fid') and v.get('n')==name]
    if len(found)==1:return str(found[0]['cid'])
    if len(values)>=100:raise UpstreamError('目标目录超过安全查询预算，请手动整理后重试',permanent=True)
    data=api.request('POST','/files/add',data={'pid':parent,'cname':name})
    cid=str(data.get('cid') or (data.get('data') or {}).get('cid') or '')
    if not cid.isdigit():raise UpstreamError('目标目录创建尚未确认')
    return cid


def upload_identity(account):
    key='rapid-upload-identity:'+str(account['id']);cached=unseal(db.setting(key,''))
    if cached.get('until',0)>time.time():return cached
    from .adapters import account_slot
    from .network_pool import provider_client
    cookie=Share115(account).cookie
    with account_slot(account),provider_client() as client:
        try:response=client.get('https://webapi.115.com/files/uploadinfo',headers={'Cookie':cookie,'User-Agent':'Mozilla/5.0'},timeout=httpx.Timeout(6,connect=3,write=6,pool=2))
        except httpx.HTTPError as error:raise Deferred('115账号身份查询短时超时，保留副本进度稍后重试',retry_after=2) from error
        if response.status_code!=200:raise UpstreamError('115上传身份暂不可用',response.status_code,600)
        data=response.json()
    if not str(data.get('user_id','')).isdigit() or not data.get('userkey'):raise UpstreamError('115上传身份未授权，请检查账号',permanent=True)
    cached={'userid':str(data['user_id']),'userkey':data['userkey'],'until':int(time.time())+3600}
    db.save_setting(key,seal(cached));return cached


def warm_identity_one():
    """Refresh a small account proof while idle, never warm whole videos."""
    from .mirror_runtime import PRIORITY_SQL
    from . import share_mirrors
    with db.tx() as c:
        if c.execute("SELECT 1 FROM replica_tasks WHERE state NOT IN ('completed','failed','expired') AND "+PRIORITY_SQL+" LIMIT 1").fetchone():return False
    for account in db.connectors('openlist'):
        if account['config'].get('driver')!='115 Cloud' or account['config'].get('receive_mirror') is False or not share_mirrors.ready(account):continue
        cached=unseal(db.setting('rapid-upload-identity:'+str(account['id']),''))
        if cached.get('until',0)>time.time()+600:continue
        gate='warm-upload-identity:'+str(account['id'])
        with db.tx() as c:
            if not c.execute("INSERT INTO operation_leases VALUES(%s,'identity-warmup',now()+interval '10 minutes') ON CONFLICT(key) DO UPDATE SET expires_at=excluded.expires_at WHERE operation_leases.expires_at<now() RETURNING key",(gate,)).fetchone():continue
        # Ignore a near-expiry proof for this background refresh only.
        try:
            if cached.get('until',0)>time.time():
                cookie=Share115(account).cookie
                from .adapters import account_slot
                from .network_pool import provider_client
                with account_slot(account),provider_client() as client:
                    response=client.get('https://webapi.115.com/files/uploadinfo',headers={'Cookie':cookie,'User-Agent':'Mozilla/5.0'},timeout=httpx.Timeout(6,connect=3,pool=2))
                response.raise_for_status();value=response.json()
                if not str(value.get('user_id','')).isdigit() or not value.get('userkey'):return False
                db.save_setting('rapid-upload-identity:'+str(account['id']),seal({'userid':str(value['user_id']),'userkey':value['userkey'],'until':int(time.time())+3600}))
            else:upload_identity(account)
            return True
        except (Deferred,UpstreamError,httpx.HTTPError):return False
    return False


def init(account,payload):
    from p115cipher import make_upload_payload,ecdh_aes_decrypt
    from .adapters import account_slot
    cookie=Share115(account).cookie
    body={'appid':0,'appversion':'36.2.28','topupload':'true','sign_key':'','sign_val':'',**payload}
    request=make_upload_payload(body)
    with account_slot(account),httpx.Client(timeout=25,trust_env=False,follow_redirects=False) as client:
        response=client.post('https://uplb.115.com/4.0/initupload.php',params=request['params'],content=request['data'],headers={'Cookie':cookie,'Content-Type':'application/x-www-form-urlencoded','User-Agent':'Mozilla/5.0 115disk/36.2.28 115Browser/36.2.28 115wangpan_android/36.2.28'})
        if response.status_code!=200:raise UpstreamError('115秒传初始化暂不可用',response.status_code,600)
        if len(response.content)>131072:raise UpstreamError('115秒传响应异常',permanent=True)
        try:return json.loads(response.content)
        except (ValueError,TypeError):pass
        try:return json.loads(ecdh_aes_decrypt(response.content[:len(response.content)&-16]))
        except (ValueError,TypeError):raise UpstreamError('115秒传响应未通过校验，请检查授权',permanent=True) from None


@contextmanager
def proof_slot(account):
    from . import play_capacity
    lease=uuid.uuid4()
    with db.tx() as c:
        live=c.execute('SELECT config,enabled FROM connectors WHERE id=%s FOR UPDATE',(account['id'],)).fetchone()
        if not live or not live['enabled']:raise Deferred('抽样来源已停用，保留秒传进度',retry_after=300)
        used=play_capacity.usage(c,account['id']);total,_,_=play_capacity.limits(live['config'])
        foreground=c.execute('SELECT 1 FROM account_waiters WHERE connector_id=%s AND expires_at>now() LIMIT 1',(account['id'],)).fetchone()
        if used['demand'] or foreground or used['playing']+used['background']>=total or used['background']>=2:raise Deferred('播放优先，秒传抽样等待空闲容量',retry_after=15)
        # One bounded <=1 MiB proof may borrow an otherwise idle shared slot.
        # It does not inherit the long-running full download concurrency cap.
        c.execute("INSERT INTO account_leases(id,connector_id,scope,expires_at) VALUES(%s,%s,%s,now()+interval '30 seconds')",(lease,account['id'],'probe:rapid:'+str(lease)))
    def check():
        with db.tx() as c:
            live=c.execute('SELECT config,enabled FROM connectors WHERE id=%s',(account['id'],)).fetchone();used=play_capacity.usage(c,account['id'])
            if not live or not live['enabled'] or used['demand'] or used['playing']+used['background']>play_capacity.limits(live['config'])[0]:raise Deferred('抽样已为播放让出容量，保留秒传进度',retry_after=15)
    try:yield check
    finally:
        with db.tx() as c:c.execute('DELETE FROM account_leases WHERE id=%s',(lease,))


def range_hash(account,path,check,size):
    import hashlib
    from urllib.parse import urljoin
    from .adapters import account_slot
    from .security import endpoint
    if not re.fullmatch(r'\d+-\d+',check):raise UpstreamError('秒传抽样范围无效',permanent=True)
    start,end=map(int,check.split('-'))
    if not 0<=start<=end<size or end-start+1>1024*1024:raise UpstreamError('秒传抽样超过1MiB预算，未下载视频',permanent=True)
    ua='JianweiReplica/1'
    # Hold a shared foreground-aware read lease for the tiny proof range only.
    with proof_slot(account) as capacity,httpx.Client(timeout=15,trust_env=False,follow_redirects=False) as client:
        url=OpenList(account).link(path,ua)
        for _ in range(4):
            endpoint(url)
            with client.stream('GET',url,headers={'User-Agent':ua,'Range':f'bytes={start}-{end}','Accept-Encoding':'identity'}) as response:
                if response.status_code in (301,302,303,307,308):url=urljoin(url,response.headers['location']);continue
                if response.status_code!=206 or response.headers.get('content-range')!=f'bytes {start}-{end}/{size}':raise UpstreamError('秒传抽样来源不支持准确Range，未拉取整片',permanent=True)
                raw=bytearray();started=time.monotonic()
                for chunk in response.iter_bytes():
                    capacity()
                    if time.monotonic()-started>15:raise Deferred('秒传抽样达到15秒预算，稍后继续',retry_after=30)
                    raw.extend(chunk)
                    if len(raw)>end-start+1:raise UpstreamError('秒传抽样返回超量',permanent=True)
                if len(raw)!=end-start+1:raise UpstreamError('秒传抽样尚未完成')
                return hashlib.sha1(raw).hexdigest().upper(),len(raw)
    raise UpstreamError('秒传抽样重定向过多',permanent=True)


def step(task,source,source_account,target_account):
    ctx=task['context'];target=Share115(target_account)
    from .mirror_directories import folder as owned_folder
    folder=owned_folder(task,target_account)
    remote=folder+'/'+safe_name(posixpath.basename(source['path']))
    cloud_path(remote,target_account['config']['root'])
    if not ctx.get('target_cid'):
        from .mirror_runtime import prepare
        cid=timed(task,'directory',prepare,task,source,target_account,target)
        checkpoint(task,ctx,target_cid=cid,remote=remote);return
    cid=ctx['target_cid']
    inspect=not ctx.get('target_empty_checked') or ctx.get('rapid_intent') or ctx.get('rapid_confirmed')
    listing=timed(task,'verify',target.request,'GET','/files',params={'aid':1,'cid':cid,'offset':0,'limit':20,'show_dir':1,'format':'json'}) if inspect else {'data':[]}
    if 'path' in listing:
        from .path_repair import native_path
        if native_path(target_account,listing,posixpath.basename(remote),str(target.addition.get('root_folder_id') or '0'))!=remote:
            raise UpstreamError('副本目录位置已改变，请恢复或重新绑定；未写入猜测路径',permanent=True)
    files=listing.get('data')
    if not isinstance(files,list):raise UpstreamError('目标副本目录快照未就绪')
    matched=[v for v in files if v.get('fid') and v.get('n')==safe_name(posixpath.basename(source['path'])) and int(v.get('s',-1))==source['size'] and str(v.get('sha','')).lower()==source['provider_hash'].lower()]
    if len(matched)==1:
        ctx.update(remote=remote,size=source['size'],cloud_received=True,remote_fid=str(matched[0]['fid']))
        OpenList(target_account).call('list',{'path':folder,'page':1,'per_page':20,'refresh':True})
        replicas.update(task,'verifying',ctx,0);return
    if files:raise UpstreamError('副本目标存在不一致文件，未覆盖',permanent=True)
    ctx['target_empty_checked']=True
    if ctx.get('rapid_intent'):
        if time.time()-ctx['rapid_intent']<120:raise Deferred('等待秒传目标回执，未重复提交',retry_after=30)
        raise UpstreamError('秒传未得到目标证明，请检查账号；未重复下单',permanent=True)
    if not ctx.get('source_fid'):
        _,fid=timed(task,'source',file_info,source,source_account,False);checkpoint(task,ctx,source_fid=fid);return
    auth=upload_identity(target_account)
    payload={'filename':safe_name(posixpath.basename(source['path'])),'fileid':source['provider_hash'].upper(),'filesize':source['size'],'target':'U_1_'+cid,'userid':auth['userid'],'userkey':auth['userkey']}
    challenge=unseal(ctx.get('rapid_challenge',''))
    if challenge and time.time()-challenge.get('created_at',0)>60:challenge={}
    if challenge:
        sign,proof_bytes=timed(task,'source',range_hash,source_account,source['path'],challenge['range'],source['size'])
        payload.update(sign_key=challenge['key'],sign_val=sign);ctx['proof_bytes']=proof_bytes
    checkpoint(task,ctx,rapid_intent=int(time.time()))
    result=timed(task,'submit',init,target_account,payload);status=int(result.get('status',0))
    if status==2:checkpoint(task,ctx,rapid_confirmed=True);return
    if status==7 and not challenge:
        checkpoint(task,ctx,rapid_intent=0,rapid_challenge=seal({'key':result['sign_key'],'range':result['sign_check'],'created_at':int(time.time())}));return
    if int(result.get('statuscode') or 0)==413 and int(ctx.get('rapid_restarts',0))<1:
        checkpoint(task,ctx,rapid_intent=0,rapid_challenge='',rapid_restarts=int(ctx.get('rapid_restarts',0))+1)
        raise Deferred('秒传抽样票据失效，退避后重新验证一次；未上传视频',retry_after=60)
    checkpoint(task,ctx,rapid_intent=0,requires_full_upload=status==1,provider_status=status)
    raise UpstreamError('供应商未接受秒传，需要完整上传或人工验证；未自动消耗VPS视频流量',int(result.get('statuscode') or 0),600,True)


def cleanup_one():
    # No share links are created by hash-based transfer. Old receipts, if any,
    # remain explicit maintenance records rather than pretending to be revoked.
    return False
