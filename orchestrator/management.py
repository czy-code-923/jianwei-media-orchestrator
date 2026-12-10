"""管理员安全、可审计内容操作；Mini App 只使用签名的有限操作桥。"""
import base64
import hashlib
import hmac
import json
import secrets
import struct
import time
import uuid
from pathlib import Path
from fastapi import Depends,HTTPException,Request
from pydantic import BaseModel,Field
from psycopg.types.json import Jsonb
from . import db,config,media,workflow
from .security import digest,seal,unseal,password_check,password_hash,local_path
from .adapters import adapter,OpenList,UpstreamError

def verify_otp(secret,code,at=None):
    if not code.isdigit() or len(code)!=6:return False
    now=int(time.time() if at is None else at)//30
    key=base64.b32decode(secret+'='*((8-len(secret)%8)%8))
    for step in range(now-1,now+2):
        raw=hmac.new(key,struct.pack('>Q',step),hashlib.sha1).digest()
        off=raw[-1]&15
        expected=str((struct.unpack('>I',raw[off:off+4])[0]&0x7fffffff)%1000000).zfill(6)
        if hmac.compare_digest(code,expected):return True
    return False

def bridge_admin(request):
    signature=request.headers.get('x-jw-admin-signature','')
    if not signature:return False
    secret=unseal(db.setting('admin_bridge_secret','')).get('token','')
    timestamp=request.headers.get('x-jw-admin-time','')
    nonce=request.headers.get('x-jw-admin-nonce','')
    uid=request.headers.get('x-jw-admin-id','')
    if len(secret)<32 or not timestamp.isdigit() or abs(time.time()-int(timestamp))>30 or len(nonce)!=32 or not uid.isdigit():
        raise HTTPException(403,'管理操作签名无效')
    # Body hash is captured by middleware before dependencies run.
    body_hash=getattr(request.state,'body_hash',hashlib.sha256(b'').hexdigest())
    path=request.url.path+('?' + request.url.query if request.url.query else '')
    text='\n'.join([timestamp,nonce,uid,request.method,path,body_hash])
    if not hmac.compare_digest(signature,hmac.new(secret.encode(),text.encode(),hashlib.sha256).hexdigest()):
        raise HTTPException(403,'管理操作签名无效')
    with db.tx() as c:
        inserted=c.execute("INSERT INTO sessions(token_hash,expires_at) VALUES(%s,now()+interval '1 minute') ON CONFLICT DO NOTHING RETURNING token_hash",('bridge:'+nonce,)).fetchone()
    if not inserted:raise HTTPException(409,'重复的管理签名')
    request.state.bridge_uid=uid
    return True

class Account(BaseModel):
    password:str=Field(min_length=1,max_length=200)
    username:str=Field(min_length=3,max_length=60)
    new_password:str=Field(default='',max_length=200)
    otp:str=Field(default='',max_length=10)

class OTPChange(BaseModel):
    password:str=Field(min_length=1,max_length=200)
    otp:str=Field(default='',max_length=10)

class Search(BaseModel):
    title:str=Field(min_length=1,max_length=250)
    identity:dict
    quality:str=Field(default='2160p',pattern='^(2160p|1080p|720p|any)$')
    policy:dict=Field(default_factory=dict)
    scope:str=Field(default='any',pattern='^(any|collection|episode)$')

class Execute(BaseModel):
    result_id:uuid.UUID
    upgrade:bool=False
    subscribe:bool=False
    collection_only:bool=False
    policy:dict=Field(default_factory=dict)

class Attach(BaseModel):
    connector_id:uuid.UUID
    path:str=Field(min_length=1,max_length=2048)
    title:str=Field(default='',max_length=250)
    identity:dict=Field(default_factory=dict)

class RequestExecution(BaseModel):
    source_mode:str|None=Field(default=None,pattern='^(auto|prefer|only)$')
    site_ids:list[uuid.UUID]|None=Field(default=None,max_length=100)

class GatewaySettings(BaseModel):
    mirror_empty_directories:int|None=Field(default=None,ge=0,le=24)
    mirror_trigger:int=Field(default=0,ge=0,le=100)
    background_reserved_slots:int=Field(default=1,ge=0,le=100)
    playback_limit:int|None=Field(default=None,ge=1,le=100)
    background_limit:int|None=Field(default=None,ge=1,le=100)
    probe_limit:int|None=Field(default=None,ge=0,le=2)
    native_id_links:bool|None=None
    delivery_mode:str|None=Field(default=None,pattern='^(direct|proxy|auto|off)$')
    stream_proxy_enabled:bool|None=None
    max_concurrent:int=Field(default=2,ge=1,le=100)
    reserved_slots:int=Field(default=0,ge=0,le=99)
    window_seconds:int=Field(default=60,ge=10,le=3600)
    max_starts:int=Field(default=10,ge=1,le=1000)
    weight:float=Field(default=1,ge=.1,le=100)
    link_ttl:int=Field(default=180,ge=5,le=600)
    interval_seconds:int|None=Field(default=None,ge=1,le=3600)
    concurrency:int|None=Field(default=None,ge=1,le=8)

def content_search(body):
    meta=media.metadata(body.identity,body.title)
    titles=[body.title,meta.get('_title',''),meta.get('original_name',''),meta.get('original_title',''),*meta.get('_aliases',[])]
    results=[]
    from . import sources
    policy=sources.normalize(body.policy|{'quality':body.quality})
    candidates=sources.collect(body.identity,body.title,titles,policy|{'_include_metered':True},force_api=True)
    catalog=sources.catalog()
    for source in catalog.values():
        for candidate in [x for x in candidates if x['source']==str(source['id'])][:100]:
            scope=media.candidate_scope(candidate)
            if body.scope=='collection' and not scope.get('pack') or body.scope=='episode' and scope.get('pack'):continue
            matched=media.matches(candidate,body.identity,titles)
            if not matched:continue
            quality=media.quality(candidate['title'])
            from . import pt_accounting
            billed=pt_accounting.billing_source(source,catalog)
            accounting=pt_accounting.estimate(billed,candidate)
            rid=uuid.uuid4()
            payload={'candidate':candidate,'identity':body.identity,'title':body.title,'quality':body.quality,'source_policy':policy}
            with db.tx() as c:
                c.execute("INSERT INTO search_results(id,secret,expires_at) VALUES(%s,%s,now()+interval '30 minutes')",(rid,seal(payload)))
            results.append({'id':str(rid),'title':candidate['title'],'size':candidate['size'],'seeders':candidate['seeders'],'quality':quality,'site':source['name'],'accounting':accounting,'download_blocked':pt_accounting.blocked_reason(billed,candidate),'collection':scope if scope.get('pack') else None,'_rank':next(i for i,x in enumerate(candidates) if x==candidate)})
    results.sort(key=lambda r:r.pop('_rank'))
    return {'items':results[:100]}

def attach(jid,body):
    row=next((x for x in db.connectors('openlist') if x['id']==body.connector_id),None)
    if not row:raise HTTPException(400,'请选择已启用的网盘账号')
    info=OpenList(row).stat(body.path)
    if info.get('is_dir') or int(info.get('size',0))<=0 or Path(body.path).suffix.lower() not in media.VIDEO:
        raise HTTPException(400,'请选择大小已核实的视频文件；目录请使用扫描入库')
    with db.tx() as c:
        job=c.execute('SELECT * FROM jobs WHERE id=%s FOR UPDATE',(jid,)).fetchone()
        if not job:raise HTTPException(404,'任务不存在')
        linked=c.execute('SELECT status FROM requests WHERE job_id=%s',(jid,)).fetchall()
        if linked and not any(x['status'] in ('accepted','downloading') for x in linked):raise HTTPException(409,'用户管理系统已结束或撤回此求片，不能继续执行')
        if job['state']=='completed':raise HTTPException(409,'任务已入库，请从资源页重刮或创建版本升级任务')
        if job['lease_until'] and job['lease_until']>c.execute('SELECT now() AS n').fetchone()['n']:
            raise HTTPException(409,'任务正在执行，请暂停后稍后重试')
        entry={'name':media.entry_name(Path(body.path).name,job['identity'],job['title']),'path':body.path,'size':int(info['size']),'connector_id':str(row['id'])}
        meta=media.metadata(job['identity'],job['title'])
        ctx=job['context']|{'files':[entry],'expected':sorted(media.expected_episodes(meta,job['identity'])),'manual_attached':True,'manual_run':True,'dispatch_hold':False}
        if not workflow.coverage([entry],job['identity'],ctx['expected']):raise HTTPException(400,'该文件未覆盖任务季集，请拆分单集或选取完整目录')
        c.execute("UPDATE jobs SET state='verifying',context=%s,attempt=0,last_error='',cancel_requested=false,next_run=now() WHERE id=%s",(Jsonb(ctx),jid))
        workflow.emit(c,job,'verifying',70,'已核实手动下载资源，进入刮削与入库')
        db.audit('manual_attach','已关联现有网盘文件，不再启动 PT 下载',jid,conn=c)
    return {'ok':True,'id':str(jid)}

def install(app,admin):
    from . import source_admin
    source_admin.install(app,admin)
    from . import feeds,notifications,replicas,metadata_history,libraries,operations,cloud_auth
    feeds.install(app,admin)
    notifications.install(app,admin)
    replicas.install(app,admin)
    metadata_history.install(app,admin)
    libraries.install(app,admin)
    operations.install(app,admin)
    from . import metadata_policy
    metadata_policy.install(app,admin)
    from . import cloud_checks,driver_auth
    cloud_checks.install(app,admin)
    driver_auth.install(app,admin)
    cloud_auth.install(app,admin)
    from . import cloud_oauth
    cloud_oauth.install(app,admin)
    from . import capacity
    capacity.install(app,admin)
    from . import resource_delete
    resource_delete.install(app,admin)

    @app.get('/api/cloud/browse',dependencies=[Depends(admin)])
    def browse(account:uuid.UUID,path:str='',page:int=1):
        row=next((x for x in db.connectors('openlist') if x['id']==account),None)
        if not row:raise HTTPException(404,'网盘账号不存在')
        root=row['config'].get('root','/')
        from .security import cloud_path
        path=cloud_path(path or root,root)
        data=OpenList(row).list(path,max(1,min(page,1000)))
        return {'path':path,'root':root,'total':data.get('total',0),'items':[{k:x.get(k) for k in ('name','size','is_dir','modified')} for x in data.get('content') or []]}

    @app.post('/api/sync/pull',dependencies=[Depends(admin)])
    def sync_now():
        from . import sync
        sync.pull()
        return {'ok':True}

    @app.get('/api/jobs/{jid}',dependencies=[Depends(admin)])
    def job_detail(jid:uuid.UUID):
        with db.tx() as c:row=c.execute('SELECT id,title,identity,policy,state,progress,last_error FROM jobs WHERE id=%s',(jid,)).fetchone()
        if not row:raise HTTPException(404,'任务不存在')
        return row

    @app.get('/api/search/poster/{filename}',dependencies=[Depends(admin)])
    def metadata_poster(filename:str):
        import re,httpx
        from fastapi.responses import Response
        if not re.fullmatch(r'[A-Za-z0-9_-]{1,150}\.(jpg|png)',filename):raise HTTPException(400,'无效图片编号')
        with httpx.Client(timeout=20,follow_redirects=False,trust_env=False) as client:
            with client.stream('GET','https://image.tmdb.org/t/p/w342/'+filename) as response:
                if response.status_code!=200:raise HTTPException(404,'海报暂不可用')
                raw=bytearray()
                for chunk in response.iter_bytes():
                    raw.extend(chunk)
                    if len(raw)>2*1024*1024:raise HTTPException(413,'海报过大')
        return Response(bytes(raw),media_type='image/png' if filename.endswith('.png') else 'image/jpeg')
    @app.get('/api/security',dependencies=[Depends(admin)])
    def security_info(request:Request):
        from .admin_accounts import current_name,totp_key
        with db.tx() as c:others=c.execute('SELECT username,enabled,created_at FROM administrators ORDER BY created_at').fetchall()
        return {'username':current_name(request),'totp_enabled':bool(db.setting(totp_key(request))),'backup_administrators':others}

    @app.put('/api/security/account',dependencies=[Depends(admin)])
    def account(body:Account,request:Request):
        from . import admin_accounts
        if not admin_accounts.check(request,body.password):raise HTTPException(403,'当前密码不正确')
        if db.setting(admin_accounts.totp_key(request)) and not verify_otp(unseal(db.setting(admin_accounts.totp_key(request)))['secret'],body.otp):raise HTTPException(403,'动态验证码不正确')
        if body.new_password and len(body.new_password)<12:raise HTTPException(400,'新密码至少 12 位')
        name=admin_accounts.current_name(request)
        if name!=admin_accounts.primary():
            if body.username!=name:raise HTTPException(400,'备用管理员用户名固定；可以修改独立密码')
            if body.new_password:
                with db.tx() as c:c.execute('UPDATE administrators SET password_hash=%s WHERE username=%s',(password_hash(body.new_password),name))
        else:
            if body.username!=name and admin_accounts.credential(body.username):raise HTTPException(409,'该管理员用户名已存在')
            if body.username!=name:
                previous_email=db.setting('recovery_email:'+name,'')
                if previous_email:db.save_setting('recovery_email:'+body.username,previous_email)
            db.save_setting('admin_username',body.username)
            if body.new_password:db.save_setting('admin_hash',password_hash(body.new_password))
        with db.tx() as c:
            c.execute('DELETE FROM sessions')
            c.execute('DELETE FROM recovery_codes WHERE username=ANY(%s)',([name,body.username],))
        db.audit('security','管理账号已更新，已有管理会话已撤销')
        return {'ok':True}

    @app.post('/api/security/totp/prepare',dependencies=[Depends(admin)])
    def totp_prepare(body:OTPChange,request:Request):
        from . import admin_accounts
        if not admin_accounts.check(request,body.password):raise HTTPException(403,'当前密码不正确')
        secret=base64.b32encode(secrets.token_bytes(20)).decode().rstrip('=')
        db.save_setting('totp_pending:'+admin_accounts.current_name(request),seal({'secret':secret,'until':int(time.time())+600}))
        return {'secret':secret,'uri':'otpauth://totp/Jianwei:'+db.setting('admin_username','admin')+'?secret='+secret+'&issuer=Jianwei'}

    @app.post('/api/security/totp/{operation}',dependencies=[Depends(admin)])
    def totp_action(operation:str,body:OTPChange,request:Request):
        from . import admin_accounts
        if not admin_accounts.check(request,body.password):raise HTTPException(403,'当前密码不正确')
        pending=unseal(db.setting('totp_pending:'+admin_accounts.current_name(request),'')) if operation=='enable' else unseal(db.setting(admin_accounts.totp_key(request),''))
        if not pending.get('secret') or pending.get('until',int(time.time())+1)<time.time() or not verify_otp(pending['secret'],body.otp):raise HTTPException(403,'动态验证码不正确或设置已过期')
        if operation not in ('enable','disable'):raise HTTPException(400,'未知操作')
        db.save_setting(admin_accounts.totp_key(request),seal({'secret':pending['secret']}) if operation=='enable' else '')
        db.save_setting('totp_pending:'+admin_accounts.current_name(request),'')
        db.audit('security','已'+('启用' if operation=='enable' else '关闭')+'管理动态验证码')
        return {'ok':True}

    @app.post('/api/search/resources',dependencies=[Depends(admin)])
    def search_resources(body:Search):return content_search(body)

    @app.get('/api/search/metadata',dependencies=[Depends(admin)])
    def search_metadata(q:str='',kind:str='tv',source:str='tmdb'):
        from . import catalog
        return catalog.search(q,kind,source)
    @app.get('/api/search/providers',dependencies=[Depends(admin)])
    def search_providers():
        from . import catalog
        return {'items':catalog.available()}
    class Auxiliary(BaseModel):
        source:str
        media_id:str
        kind:str='tv'
    @app.post('/api/search/resolve',dependencies=[Depends(admin)])
    def resolve_metadata(body:Auxiliary):
        from . import catalog
        return catalog.resolve_aux(body.source,body.media_id,body.kind)
    @app.get('/api/metadata/providers',dependencies=[Depends(admin)])
    def metadata_providers():
        from .providers import CATALOG
        rows=db.connectors(enabled=False)
        return {'items':[dict(kind=kind,**data,connections=[{'id':r['id'],'name':r['name'],'enabled':r['enabled'],'health':r['health'],'configured':bool(r['secret']) or kind in ('bangumi','tvmaze','openlibrary','musicbrainz')} for r in rows if r['kind']==kind]) for kind,data in CATALOG.items()], 'fallback':['TMDB 对应图片角色','手工绑定的辅助资料源','限量提取真实首帧','横竖版备用图；清晰标明非原始剧照']}

    @app.post('/api/metadata/providers/enable-public',dependencies=[Depends(admin)])
    def enable_public_metadata():
        from .providers import public_defaults
        public_defaults();db.audit('metadata_config','已启用公开 Bangumi、TVmaze 与 Open Library；无需登录凭据')
        return {'ok':True}

    @app.post('/api/search/execute',dependencies=[Depends(admin)])
    def search_execute(body:Execute):
        with db.tx() as c:row=c.execute('SELECT secret FROM search_results WHERE id=%s AND expires_at>now()',(body.result_id,)).fetchone()
        if not row:raise HTTPException(410,'检索结果已过期，请重新搜索')
        data=unseal(row['secret'])
        from .operations import storage_policy
        selected_quality=media.quality(data['candidate']['title'])['resolution']
        chosen_policy=storage_policy(body.policy)|{'quality':selected_quality if selected_quality!='unknown' else data['quality'],'upgrade':body.upgrade}
        if body.subscribe and (data['identity'].get('media_type')!='tv' or not data['identity'].get('season')):raise HTTPException(400,'追新需指定剧集季数')
        identity=dict(data['identity'])
        if body.collection_only:
            scope=media.candidate_scope(data['candidate'])
            if identity.get('media_type')!='tv' or not scope.get('pack') or not scope.get('start') or not scope.get('season'):
                raise HTTPException(400,'仅合集执行需明确季数和起止集；请先指定范围后重新检索')
            identity.pop('episode',None);identity.update(season=scope['season'],episode_start=scope['start'],episode_end=scope['end'])
            chosen_policy['collection_only']=True
        job=workflow.create_job(data['title'],identity,chosen_policy)
        if body.subscribe:
            ident=dict(identity);start=ident.pop('episode',ident.get('episode_start',1))
            if not body.collection_only:ident.pop('episode_start',None);ident.pop('episode_end',None)
            sid=uuid.uuid5(uuid.NAMESPACE_URL,'jianwei-subscription:'+media.asset_key(ident))
            with db.tx() as c:c.execute('INSERT INTO subscriptions(id,title,identity,policy,enabled) VALUES(%s,%s,%s,%s,true) ON CONFLICT(id) DO UPDATE SET policy=excluded.policy,enabled=true,next_run=now()',
                (sid,data['title'],Jsonb(ident),Jsonb(chosen_policy|{'start_episode':start,'subscription_mode':'collection' if body.collection_only else 'episodes','source_mode':'prefer','site_ids':[data['candidate']['source']]})))
        if job['state']!='searching':return {'id':job['id'],'state':job['state'],'message':'已关联同媒体任务，未重复创建'}
        with db.tx() as c:
            candidate=data['candidate']
            if candidate.get('url'):candidate['url_secret']=seal({'url':candidate.pop('url')})
            c.execute('UPDATE jobs SET context=context||%s,policy=policy||%s,next_run=now() WHERE id=%s',(Jsonb({'selected_candidate':candidate,'manual_run':True}),Jsonb(chosen_policy),job['id']))
        db.audit('manual_execute','已选定资源站点候选，仍先核实已有资源',job['id'])
        return {'id':job['id'],'state':job['state']}

    @app.post('/api/jobs/{jid}/attach',dependencies=[Depends(admin)])
    def job_attach(jid:uuid.UUID,body:Attach):return attach(jid,body)

    @app.post('/api/resources/{rid}/organize',dependencies=[Depends(admin)])
    def resource_organize(rid:uuid.UUID):
        from .recognition import queue_resource
        return queue_resource(rid)

    def execute_job(jid:uuid.UUID,source_selection=None):
        with db.tx() as c:
            job=c.execute('SELECT * FROM jobs WHERE id=%s FOR UPDATE',(jid,)).fetchone()
            if not job:raise HTTPException(404,'任务不存在')
            if job['state'] in ('completed','cancelled','failed'):raise HTTPException(409,'任务已结束，请新建任务或在用户管理系统重试求片')
            if job['cancel_requested'] or job['archived_at']:raise HTTPException(409,'任务已取消或移入回收站，不能执行')
            linked=c.execute('SELECT status FROM requests WHERE job_id=%s',(jid,)).fetchall()
            if linked and not any(x['status'] in ('accepted','downloading') for x in linked):raise HTTPException(409,'用户管理系统已结束或撤回此求片，不能继续执行')
            state=job['context'].get('_resume_state','searching') if job['state']=='blocked' else job['state']
            if source_selection is not None:
                from . import sources
                selected=sources.normalize(job['policy']|source_selection)
                changes={k:selected[k] for k in ('source_mode','site_ids')}
                if any(job['policy'].get(k)!=v for k,v in changes.items()):
                    if state!='searching' or job.get('lease_until') and job['lease_until'].timestamp()>time.time() or any(job['context'].get(k) for k in ('selected_candidate','candidate','torrent_hash','dian_feed_id')):
                        raise HTTPException(409,'任务已开始检索或下单，不能覆盖下载源；请结束原任务后重试，避免重复下载与保种冲突')
                    if any(sid not in sources.catalog() for sid in changes['site_ids']):raise HTTPException(409,'所选下载来源已移除，请刷新后重新选择')
                    c.execute('UPDATE jobs SET policy=policy||%s WHERE id=%s',(Jsonb(changes),jid))
                    db.audit('request_source','求片下载来源已明确选择；仍执行分享率、暂停、季集和容量保护',jid,changes,conn=c)
            c.execute('UPDATE jobs SET state=%s,next_run=now(),attempt=0,last_error=%s,context=context||%s WHERE id=%s',(state,'',Jsonb({'manual_run':True,'dispatch_hold':False,'execution_confirmed':True}),jid))
            if job['context'].get('dian_feed_id'):
                fid=uuid.UUID(job['context']['dian_feed_id'])
                c.execute("UPDATE feeds SET manual_requested=(config->>'intake_scan_complete' IS DISTINCT FROM 'true'),next_run=now() WHERE id=%s AND config->>'deleted' IS DISTINCT FROM 'true'",(fid,))
                c.execute("UPDATE feed_entries SET manual_run=true,next_run=now() WHERE feed_id=%s AND state IN ('pending','transferring')",(fid,))
        db.audit('manual_execute','已提交立即执行，仍遵守账号限速和容量限制',jid)
        return {'ok':True}

    @app.post('/api/jobs/{jid}/execute',dependencies=[Depends(admin)])
    def job_execute(jid:uuid.UUID):return execute_job(jid)

    @app.post('/api/requests/{key}/execute',dependencies=[Depends(admin)])
    def request_execute(key:str,body:RequestExecution|None=None):
        from . import sync
        sync.pull()
        with db.tx() as c:request=c.execute('SELECT * FROM requests WHERE require_key=%s',(key,)).fetchone()
        if not request or not request['job_id']:raise HTTPException(409,'请求尚未审核或缺少已确认的 TMDB / TVDB 编号')
        if request['status'] not in ('accepted','downloading') or request['archived_at']:raise HTTPException(409,'求片已结束或删除，不能执行')
        selection=body.model_dump(mode='json',exclude_none=True) if body else {}
        return execute_job(request['job_id'],selection or None)

    @app.post('/api/jobs/{jid}/{action}',dependencies=[Depends(admin)])
    def archive_job(jid:uuid.UUID,action:str):
        if action not in ('archive','restore'):raise HTTPException(404,'未知操作')
        with db.tx() as c:
            job=c.execute('SELECT * FROM jobs WHERE id=%s FOR UPDATE',(jid,)).fetchone()
            if not job or job['state'] not in workflow.TERMINAL:raise HTTPException(409,'只能清理已结束任务的记录')
            if c.execute('SELECT 1 FROM outbox WHERE job_id=%s AND sent_at IS NULL',(jid,)).fetchone():raise HTTPException(409,'状态回执尚未完成，请稍后清理')
            c.execute('UPDATE jobs SET archived_at='+('now()' if action=='archive' else 'NULL')+' WHERE id=%s',(jid,))
            db.audit('record_cleanup','任务记录'+('已移至回收站' if action=='archive' else '已恢复')+'；媒体文件保留',jid,conn=c)
        return {'ok':True}

    @app.get('/api/operations',dependencies=[Depends(admin)])
    def operations(kind:str='',archived:bool=False,page:int=1,q:str='',state:str=''):
        page=max(1,min(page,100000));where="(%s='' OR kind=%s) AND (archived_at IS NOT NULL)=%s AND title ILIKE %s AND (%s='' OR state=%s)";args=(kind,kind,archived,'%'+q[:200]+'%',state,state)
        with db.tx() as c:
            rows=c.execute('SELECT * FROM media_operations WHERE '+where+' ORDER BY created_at DESC LIMIT 30 OFFSET %s',args+((page-1)*30,)).fetchall()
            total=c.execute('SELECT count(*) AS n FROM media_operations WHERE '+where,args).fetchone()['n']
        return {'items':rows,'total':total,'page':page,'page_size':30}

    @app.post('/api/operations/{oid}/{action}',dependencies=[Depends(admin)])
    def operation_archive(oid:uuid.UUID,action:str,confirmation:str=''):
        if action not in ('archive','restore','purge'):raise HTTPException(400,'未知操作')
        if action=='purge' and confirmation!='清理记录':raise HTTPException(400,'请确认永久清理处理记录')
        with db.tx() as c:
            row=c.execute('SELECT state,archived_at FROM media_operations WHERE id=%s FOR UPDATE',(oid,)).fetchone()
            if not row:raise HTTPException(404,'处理记录不存在')
            if row['state'] not in ('completed','failed','skipped'):raise HTTPException(409,'运行中的处理记录不能清理')
            if action=='purge':
                if not row['archived_at']:raise HTTPException(409,'请先归档处理记录')
                c.execute('DELETE FROM media_operations WHERE id=%s',(oid,))
            else:c.execute('UPDATE media_operations SET archived_at='+('now()' if action=='archive' else 'NULL')+' WHERE id=%s',(oid,))
            db.audit('operation_record',{'archive':'归档','restore':'恢复','purge':'永久清理'}[action]+'处理记录；不删除资源、元数据及映射',oid,conn=c)
        return {'ok':True}

    @app.delete('/api/jobs/{jid}',dependencies=[Depends(admin)])
    def purge_job(jid:uuid.UUID):
        with db.tx() as c:
            job=c.execute('SELECT * FROM jobs WHERE id=%s FOR UPDATE',(jid,)).fetchone()
            if not job or not job['archived_at'] or job['state'] not in workflow.TERMINAL:raise HTTPException(409,'请先将已结束任务移至回收站')
            if c.execute('SELECT 1 FROM outbox WHERE job_id=%s AND sent_at IS NULL',(jid,)).fetchone():raise HTTPException(409,'仍有未完成的状态回执')
            if c.execute("SELECT 1 FROM notification_outbox WHERE job_id=%s AND state='pending'",(jid,)).fetchone():raise HTTPException(409,'仍有未发送的频道通知')
            c.execute('DELETE FROM outbox WHERE job_id=%s',(jid,))
            c.execute('DELETE FROM cleanup_receipts WHERE job_id=%s',(jid,))
            c.execute('DELETE FROM notification_outbox WHERE job_id=%s',(jid,))
            c.execute('UPDATE requests SET job_id=NULL,job_record_state=%s,job_record_id=%s WHERE job_id=%s',(job['state'],jid,jid))
            c.execute('UPDATE feed_entries SET job_id=NULL WHERE job_id=%s',(jid,))
            c.execute('DELETE FROM jobs WHERE id=%s',(jid,))
            db.audit('record_purge','已永久清理归档任务的队列记录；媒体文件、资源映射与元数据保留',jid,conn=c)
        return {'ok':True}

    @app.get('/api/gateway/status',dependencies=[Depends(admin)])
    def gateway_status():
        with db.tx() as c:
            leases=c.execute("SELECT connector_id,item_id,state,count(*) AS viewers,max(expires_at) AS expires_at FROM playback_leases WHERE expires_at>now() GROUP BY connector_id,item_id,state").fetchall()
            hot=c.execute("SELECT item_id,count(DISTINCT viewer) AS viewers FROM playback_leases WHERE expires_at>now() AND state='playing' GROUP BY item_id ORDER BY viewers DESC LIMIT 20").fetchall()
        with db.tx() as c:
            loads=c.execute("SELECT c.id,(SELECT count(*) FROM playback_starts s WHERE s.connector_id=c.id AND s.created_at>now()-coalesce((c.config->>'play_window_seconds')::int,60)*interval '1 second') AS starts,(SELECT count(*) FROM account_leases a WHERE a.connector_id=c.id AND a.scope='download' AND a.expires_at>now()) AS downloads,(SELECT count(*) FROM account_leases a WHERE a.connector_id=c.id AND a.scope LIKE 'probe:%%' AND a.expires_at>now()) AS probes FROM connectors c WHERE c.kind='openlist'").fetchall()
        from .scheduling import PROFILES,profile
        from .mirror_directories import snapshot
        return {'directory_pool':snapshot(),'account_load':loads,'leases':leases,'hot':hot,'profiles':[profile(k) for k in PROFILES],'settings':db.setting('gateway_policy',{'overflow':'retry','retry_after':10,'hot_threshold':3,'max_replicas':3,'auto_replicate':False})}

    @app.put('/api/gateway/accounts/{cid}',dependencies=[Depends(admin)])
    def gateway_account(cid:uuid.UUID,body:GatewaySettings):
        if body.mirror_empty_directories==1:raise HTTPException(400,'空目录储备请选择0自动或2–24个')
        if body.reserved_slots>=body.max_concurrent:raise HTTPException(400,'预留槽位必须小于总播放槽位')
        total=body.max_concurrent-body.reserved_slots
        if total<1 or body.playback_limit is not None and body.playback_limit>total or body.background_limit is not None and body.background_limit>total:raise HTTPException(400,'可用总槽位至少1，播放/后台各自上限不能超过可用总槽位')
        if body.probe_limit is not None and body.probe_limit>min(total,body.background_limit or total):raise HTTPException(400,'资料探测上限不能超过共享后台上限')
        with db.tx() as c:current=c.execute("SELECT * FROM connectors WHERE id=%s AND kind='openlist'",(cid,)).fetchone()
        if not current:raise HTTPException(404,'网盘账号不存在')
        if body.native_id_links and current['config'].get('driver')!='115 Cloud':raise HTTPException(409,'稳定编号取源目前仅适用于已验证的115 Cloud驱动')
        from .tv_playback import only_proxy
        if body.delivery_mode in ('direct','auto') and (not current['config'].get('redirect_compatible') or only_proxy(current['config'])):
            raise HTTPException(409,'请先用该账号的样本完成302直链验证，再选择包含直链的策略')
        if body.delivery_mode is not None:body.stream_proxy_enabled=body.delivery_mode in ('proxy','auto')
        proxy_result={}
        if body.stream_proxy_enabled is not None:
            from . import cloud
            try:proxy_result=cloud.sync_stream_proxy(cid,body.stream_proxy_enabled)
            except Exception:raise HTTPException(409,'未能同步挂载的原生代理能力，账号开关未保存；请检查授权和挂载') from None
        cfg={'mirror_trigger':body.mirror_trigger,'play_max_concurrent':body.max_concurrent,'play_reserved_slots':body.reserved_slots,'background_reserved_slots':body.background_reserved_slots,'play_window_seconds':body.window_seconds,'play_max_starts':body.max_starts,'weight':body.weight,'link_ttl':body.link_ttl}
        if body.mirror_empty_directories is not None:cfg['mirror_empty_directories']=body.mirror_empty_directories
        cfg|={'playback_limit':body.playback_limit or min(total,int(current['config'].get('playback_limit',total))),'background_limit':body.background_limit or min(total,int(current['config'].get('background_limit',1)))}
        if body.probe_limit is not None:cfg['probe_limit']=body.probe_limit
        if body.native_id_links is not None:cfg['native_id_links']=body.native_id_links
        for key in ('interval_seconds','concurrency'):
            if getattr(body,key) is not None:cfg[key]=getattr(body,key)
        if body.stream_proxy_enabled is not None:cfg['stream_proxy_enabled']=body.stream_proxy_enabled
        if body.delivery_mode is not None:cfg['delivery_mode']=body.delivery_mode
        elif body.stream_proxy_enabled is not None:cfg['delivery_mode']='proxy' if body.stream_proxy_enabled else 'direct' if current['config'].get('redirect_compatible') else 'off'
        with db.tx() as c:
            if not c.execute("UPDATE connectors SET config=config||%s WHERE id=%s AND kind='openlist' RETURNING id",(Jsonb(cfg),cid)).fetchone():raise HTTPException(404,'网盘账号不存在')
            c.execute('DELETE FROM link_cache WHERE connector_id=%s',(cid,))
            db.audit('gateway_config','已更新账号播放槽位、时间窗口与权重；不改变驱动接口并发',cid,conn=c)
        return {'ok':True,**proxy_result}
