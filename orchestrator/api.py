import hmac
import json
import os
import secrets
import shutil
import uuid
from contextlib import asynccontextmanager
from pathlib import Path

import httpx
from fastapi import Depends, FastAPI, HTTPException, Request, Response
from fastapi.responses import FileResponse, JSONResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel, Field
from psycopg.types.json import Jsonb
from . import config, db, media, workflow
from . import cloud
from .adapters import CAPABILITIES, REGISTRY, adapter, ConfirmationRejected
from .media import TMDB, TVDB
from .music import MusicBrainz
from .security import GuardError, digest, endpoint, local_path, password_check, password_hash, redacted_error, seal, unseal

REGISTRY.update(tmdb=TMDB,tvdb=TVDB,musicbrainz=MusicBrainz)
from . import providers
REGISTRY.update(providers.REGISTRY)
for _kind in providers.REGISTRY:CAPABILITIES[_kind]={'metadata':True,'supplemental':True,'public':True}

@asynccontextmanager
async def lifespan(app):
    config.ROOT.mkdir(parents=True,exist_ok=True)
    for name in ('metadata','staging','downloads','library/movies','library/tv'):
        (config.ROOT/name).mkdir(parents=True,exist_ok=True)
    db.migrate()
    if not db.setting('admin_hash'):
        p=config.ROOT/'initial-admin.txt'
        initial=secrets.token_urlsafe(24)
        with p.open('w',encoding='utf-8') as f:
            f.write(initial+'\n')
        os.chmod(p,0o600)
        db.save_setting('admin_hash',password_hash(initial))
    yield

app=FastAPI(title='见微 · 媒体管家',docs_url=None,redoc_url=None,openapi_url=None,lifespan=lifespan)

@app.middleware('http')
async def protection(request,call_next):
    if int(request.headers.get('content-length','0') or 0)>131072:
        return JSONResponse({'detail':'请求内容过大'},413)
    if request.headers.get('x-jw-admin-signature'):
        import hashlib
        request.state.body_hash=hashlib.sha256(await request.body()).hexdigest()
    if request.method not in ('GET','HEAD','OPTIONS'):
        origin=request.headers.get('origin','')
        allowed={x for x in os.getenv('JW_ORIGINS','http://127.0.0.1:13100,http://localhost:13100').split(',') if x}
        if (origin and origin not in allowed) or request.headers.get('x-jw-intent')!='admin':
            return JSONResponse({'detail':'请从媒体管家页面提交操作'},403)
    response=await call_next(request)
    response.headers['Cache-Control']='no-store'
    response.headers['X-Content-Type-Options']='nosniff'
    response.headers['Referrer-Policy']='no-referrer'
    response.headers['X-Frame-Options']='DENY'
    response.headers['Content-Security-Policy']="default-src 'self'; script-src 'self'; style-src 'self'; img-src 'self' data:; connect-src 'self'; frame-ancestors 'none'; base-uri 'none'; form-action 'self'"
    return response

@app.exception_handler(Exception)
async def unexpected(request,exc):
    db.audit('api_error',redacted_error(exc))
    return JSONResponse({'detail':'操作未完成，请查看告警或检查连接配置'},500)

def admin(request:Request):
    from .request_guard import admit
    from .management import bridge_admin
    if bridge_admin(request):
        admit(request,'bridge:'+request.state.bridge_uid)
        return
    token=request.cookies.get('jw_admin','')
    if len(token)<32:
        raise HTTPException(401,'请登录管理后台')
    with db.tx() as c:
        row=c.execute('SELECT token_hash,username FROM sessions WHERE token_hash=%s AND expires_at>now()',(digest(token),)).fetchone()
    from .admin_accounts import credential
    if not row or row.get('username') and not credential(row['username']):
        raise HTTPException(401,'管理会话已过期')
    admit(request,'local:'+str(row.get('username') or 'primary'))

class Login(BaseModel):
    password:str=Field(min_length=1,max_length=200)
    username:str=Field(default='',max_length=100)
    otp:str=Field(default='',max_length=10)

@app.post('/api/login')
def login(body:Login,request:Request,response:Response):
    ip=request.client.host
    with db.tx() as c:
        row=c.execute("INSERT INTO rate_limits(key,count,reset_at) VALUES(%s,1,now()+interval '10 minutes') ON CONFLICT(key) DO UPDATE SET count=CASE WHEN rate_limits.reset_at<now() THEN 1 ELSE rate_limits.count+1 END,reset_at=CASE WHEN rate_limits.reset_at<now() THEN excluded.reset_at ELSE rate_limits.reset_at END RETURNING count",('login:'+ip,)).fetchone()
    if row['count']>10:
        raise HTTPException(429,'登录尝试过多，请十分钟后再试')
    from .admin_accounts import credential
    record=credential(body.username)
    if not record or not password_check(body.password,record['password_hash']):
        raise HTTPException(401,'账号或密码不正确')
    from .management import verify_otp
    otp=db.setting('admin_totp','') if record.get('primary') else db.setting('admin_totp:'+body.username,record.get('totp',''))
    if otp and not verify_otp(unseal(otp)['secret'],body.otp):
        raise HTTPException(401,'请输入有效的动态验证码')
    token=secrets.token_urlsafe(40)
    with db.tx() as c:
        c.execute("INSERT INTO sessions(token_hash,expires_at,username) VALUES(%s,now()+interval '8 hours',%s)",(digest(token),body.username))
    response.set_cookie('jw_admin',token,httponly=True,secure=request.url.scheme=='https' or request.headers.get('x-forwarded-proto')=='https',samesite='strict',max_age=28800)
    return {'ok':True}

@app.post('/api/logout',dependencies=[Depends(admin)])
def logout(request:Request,response:Response):
    with db.tx() as c:
        c.execute('DELETE FROM sessions WHERE token_hash=%s',(digest(request.cookies.get('jw_admin','')),))
    response.delete_cookie('jw_admin')
    return {'ok':True}

@app.get('/health')
def health():
    with db.tx() as c:
        c.execute('SELECT 1')
    return {'ok':True,'version':config.VERSION}

@app.get('/api/cloud/drivers',dependencies=[Depends(admin)])
def cloud_drivers():
    return cloud.available()

class CloudAccount(BaseModel):
    name:str=Field(min_length=1,max_length=100)
    driver:str=Field(max_length=100)
    mount_path:str=Field(max_length=100)
    addition:dict=Field(default_factory=dict)

@app.post('/api/cloud/accounts',dependencies=[Depends(admin)])
def cloud_account(body:CloudAccount):
    try:
        return cloud.save(body.model_dump())
    except ValueError as e:
        raise HTTPException(400,str(e)) from e

@app.get('/api/overview',dependencies=[Depends(admin)])
def overview():
    with db.tx() as c:
        states=c.execute('SELECT state,count(*) AS count FROM jobs GROUP BY state').fetchall()
        counts={x['state']:x['count'] for x in states}
        resources=c.execute('SELECT count(*) AS count FROM resources WHERE available').fetchone()['count']
        outbox=c.execute('SELECT count(*) AS count FROM outbox WHERE sent_at IS NULL').fetchone()['count']
        errors=c.execute("SELECT count(*) AS count FROM audit WHERE created_at>now()-interval '24 hours' AND category LIKE '%%error%%'").fetchone()['count']
        audit=c.execute('SELECT * FROM audit ORDER BY id DESC LIMIT 12').fetchall()
        recent=c.execute("SELECT id,title,state,progress,identity,policy,last_error,updated_at,coalesce(context->>'dispatch_hold','false')='true' AS awaiting_dispatch FROM jobs WHERE archived_at IS NULL ORDER BY (state IN ('cancelled','failed')),updated_at DESC LIMIT 5").fetchall()
        subscriptions=c.execute('SELECT id,title,identity,enabled,last_checked,last_count,next_run,last_error FROM subscriptions ORDER BY last_checked DESC NULLS LAST LIMIT 6').fetchall()
        for sub in subscriptions:
            identity=sub['identity'];season=int(identity.get('season') or 0)
            latest=c.execute("SELECT identity->>'season' AS season,identity->>'episode' AS episode FROM resources WHERE available AND retired_at IS NULL AND emby_item_id<>'' AND identity @> %s AND identity->>'season' ~ '^[0-9]{1,6}$' AND identity->>'episode' ~ '^[0-9]{1,6}$' AND (%s=0 OR identity->>'season'=%s) ORDER BY (identity->>'season')::int DESC,(identity->>'episode')::int DESC LIMIT 1",(Jsonb({k:identity[k] for k in ('source','media_id','media_type') if k in identity}),season,str(season))).fetchone()
            if latest:sub.update(latest_season=int(latest['season']),latest_episode=int(latest['episode']))
        accounts=c.execute("SELECT c.id,count(l.viewer) FILTER(WHERE l.expires_at>now()) AS active FROM connectors c LEFT JOIN playback_leases l ON l.connector_id=c.id GROUP BY c.id").fetchall()
        today=c.execute("SELECT count(*) AS count FROM jobs WHERE state='completed' AND updated_at>=date_trunc('day',now() AT TIME ZONE 'Asia/Shanghai') AT TIME ZONE 'Asia/Shanghai'").fetchone()['count']
    disk=shutil.disk_usage(config.ROOT)
    return {'version':config.VERSION,'counts':counts,'resources':resources,'outbox':outbox,'errors':errors,
            'free_gb':round(disk.free/1024**3,1),'total_gb':round(disk.total/1024**3,1),'system':db.system(),'audit':audit,
            'recent_jobs':recent,'subscriptions':subscriptions,'account_load':accounts,'completed_today':today,
            'worker_seen':db.setting('worker_seen',0),'metadata_writable':os.access(config.ROOT/'metadata',os.W_OK)}

@app.get('/api/subscriptions/{sid}/poster',dependencies=[Depends(admin)])
def subscription_poster(sid:uuid.UUID):
    with db.tx() as c:
        row=c.execute('SELECT identity FROM subscriptions WHERE id=%s',(sid,)).fetchone()
    if not row:raise HTTPException(404,'订阅不存在')
    p=config.ROOT/'metadata'/digest(media.asset_key(row['identity']))/'poster.jpg'
    if not p.is_file():raise HTTPException(404,'暂无海报')
    return FileResponse(p,media_type='image/jpeg')

@app.get('/api/connectors',dependencies=[Depends(admin)])
def connectors():
    rows=db.connectors(enabled=False)
    for r in rows:
        r['configured']=bool(r.pop('secret'))
        r['capabilities']=CAPABILITIES.get(r['kind'],{})
    return {'items':rows,'kinds':list(REGISTRY),'dianying':{'status':'browser_ui','url':'https://m.dian115.com/announcements','message':'癫影使用TMDB作品路由和正常网页采集；OpenAPI仍需要站方批准的SDK，不模拟其认证。'}}

class Connector(BaseModel):
    kind:str=Field(max_length=30)
    name:str=Field(min_length=1,max_length=100)
    enabled:bool=False
    config:dict=Field(default_factory=dict)
    credentials:dict|None=None

@app.get('/api/connectors/{cid}/dian-budget',dependencies=[Depends(admin)])
def dian_budget(cid:uuid.UUID):
    from .dianying import budget
    row=next((x for x in db.connectors('dianying',enabled=False) if x['id']==cid),None)
    if not row:raise HTTPException(404,'未找到癫影连接')
    return budget(row)

@app.put('/api/connectors/{cid}',dependencies=[Depends(admin)])
def save_connector(cid:uuid.UUID,body:Connector):
    if body.kind not in REGISTRY:
        raise HTTPException(400,'未支持的接口类型')
    cfg=body.config
    if body.kind=='dianying':
        from .dianying import validate_config
        cfg=validate_config(cfg)
    from urllib.parse import urlsplit,parse_qs
    if any(x.lower() in ('apikey','api_key','token','password','cookie','secret') for x in parse_qs(urlsplit(cfg.get('url','')).query)):
        raise HTTPException(400,'请将地址中的密钥移到凭据栏，避免在页面回显')
    url=endpoint(cfg.get('url',''),bool(cfg.get('allow_private')))
    if body.kind in ('mteam','tmdb','tvdb','musicbrainz',*providers.REGISTRY) and cfg.get('allow_private'):
        raise HTTPException(400,'公共资料源不允许私网地址')
    cfg['url']=url
    if not 1<=int(cfg.get('concurrency',1))<=8 or not 1<=int(cfg.get('interval_seconds',5))<=3600:
        raise HTTPException(400,'并发需为 1–8，请求间隔需为 1–3600 秒')
    if body.kind=='openlist':
        from .security import cloud_path
        cloud_path(cfg.get('root','/'))
        if cfg.get('provider_capabilities',{}).get('only_proxy') and cfg.get('redirect_compatible'):
            raise HTTPException(400,'仅代理型驱动不能启用302；请选择兼容账号作为播放副本')
    with db.tx() as c:
        old=c.execute('SELECT * FROM connectors WHERE id=%s FOR UPDATE',(cid,)).fetchone()
        if old and (old['config'].get('deleting') or old['config'].get('deleted')):
            raise HTTPException(409,'连接正在移除或已移除，请完成移除流程；需要使用时重新接入')
        if old and old['config'].get('managed_cloud'):
            for key in ['root','driver','managed_cloud','provider_capabilities']:
                cfg[key]=old['config'].get(key)
            if cfg.get('provider_capabilities',{}).get('only_proxy') and not cfg.get('tv_playback_id'):
                cfg['redirect_compatible']=False
        encrypted=seal(unseal(old['secret']) | body.credentials if old else body.credentials) if body.credentials is not None else old['secret'] if old else ''
        if old and old['kind']!=body.kind:
            raise HTTPException(409,'已有连接不可修改类型')
        c.execute('INSERT INTO connectors(id,kind,name,enabled,config,secret) VALUES(%s,%s,%s,%s,%s,%s) ON CONFLICT(id) DO UPDATE SET name=excluded.name,enabled=excluded.enabled,config=excluded.config,secret=excluded.secret,failures=0,circuit_until=NULL,next_allowed=now()',
                   (cid,body.kind,body.name,body.enabled,Jsonb(cfg),encrypted))
        c.execute('DELETE FROM link_cache WHERE connector_id=%s',(cid,))
        db.audit('config','连接配置已保存，凭据已加密',cid,conn=c)
    return {'ok':True,'id':cid}

@app.post('/api/connectors/{cid}/test',dependencies=[Depends(admin)])
def test_connector(cid:uuid.UUID):
    with db.tx() as c:
        row=c.execute('SELECT * FROM connectors WHERE id=%s FOR UPDATE',(cid,)).fetchone()
        if row and (row['config'].get('deleting') or row['config'].get('deleted')):
            raise HTTPException(409,'连接正在移除或已移除，不能通过连通性测试重新启用')
        if row:row=c.execute('UPDATE connectors SET circuit_until=NULL,failures=0,next_allowed=now() WHERE id=%s RETURNING *',(cid,)).fetchone()
    if not row:
        raise HTTPException(404,'连接不存在')
    # A connectivity test must never override the administrator's disabled state.
    try:
        result=adapter(row).test()
        with db.tx() as c:
            c.execute('UPDATE connectors SET last_test=now(),health=health||%s WHERE id=%s',(Jsonb(result),cid))
        return result
    except Exception as e:
        with db.tx() as c:c.execute('UPDATE connectors SET health=health||%s,last_test=now() WHERE id=%s',(Jsonb({'ok':False,'message':redacted_error(e)}),cid))
        db.audit('connection_error',redacted_error(e),cid)
        raise HTTPException(400,redacted_error(e)) from e

@app.get('/api/jobs',dependencies=[Depends(admin)])
def jobs(page:int=1,state:str='',archived:bool=False,q:str=''):
    page=max(1,min(page,100000));where="(%s='' OR state=%s) AND (archived_at IS NOT NULL)=%s AND (title ILIKE %s OR asset_key ILIKE %s)";args=(state,state,archived,'%'+q[:200]+'%','%'+q[:200]+'%')
    with db.tx() as c:
        rows=c.execute("SELECT id,asset_key,title,identity,policy,state,progress,attempt,last_error,cancel_requested,created_at,updated_at,coalesce(context->>'dispatch_hold','false')='true' AS awaiting_dispatch,coalesce(context->>'_waiting_sources','false')='true' AS waiting_sources,next_run,EXISTS(SELECT 1 FROM requests r WHERE r.job_id=jobs.id) AS request_linked FROM jobs WHERE "+where+' ORDER BY created_at DESC LIMIT 30 OFFSET %s',args+((page-1)*30,)).fetchall()
        total=c.execute('SELECT count(*) AS n FROM jobs WHERE '+where,args).fetchone()['n']
    return {'items':rows,'total':total,'page':page,'page_size':30}

class Job(BaseModel):
    title:str=Field(min_length=1,max_length=250)
    identity:dict
    policy:dict=Field(default_factory=dict)

@app.post('/api/jobs',dependencies=[Depends(admin)])
def job_create(body:Job):
    row=workflow.create_job(body.title,body.identity,body.policy)
    return {'id':row['id'],'state':row['state']}

@app.post('/api/jobs/{jid}/cancel',dependencies=[Depends(admin)])
def cancel(jid:uuid.UUID):
    with db.tx() as c:
        if not c.execute("UPDATE jobs SET cancel_requested=true,next_run=now(),context=context||'{\"manual_run\":true}'::jsonb WHERE id=%s AND state NOT IN ('completed','failed','cancelled') RETURNING id",(jid,)).fetchone():raise HTTPException(409,'任务不存在或已结束')
        db.audit('cancel','已请求取消任务；下载源和远端文件保留',jid,conn=c)
    return {'ok':True}

@app.post('/api/jobs/{jid}/retry',dependencies=[Depends(admin)])
def retry(jid:uuid.UUID):
    with db.tx() as c:
        job=c.execute('SELECT * FROM jobs WHERE id=%s FOR UPDATE',(jid,)).fetchone()
        if c.execute("SELECT 1 FROM download_deletions WHERE job_id=%s AND state IN ('queued','detached')",(jid,)).fetchone():raise HTTPException(409,'本地源处理正在执行，请等待完成后重试任务')
        linked=c.execute('SELECT 1 FROM requests WHERE job_id=%s',(jid,)).fetchone()
        if not job or job['state'] not in ('blocked','failed') or (job['state']=='failed' and linked):
            raise HTTPException(409,'待配置与独立失败任务可恢复；已失败求片请在用户管理系统审核重试')
        if job['context'].get('dispatch_hold'):raise HTTPException(409,'此求片正在等待分派，请选择匹配已有网盘或执行检索与下载')
        state=job['context'].get('_resume_state','searching')
        c.execute("UPDATE jobs SET state=%s,cancel_requested=false,attempt=0,last_error='',next_run=now(),context=context||'{\"manual_run\":true}'::jsonb WHERE id=%s",(state,jid))
    return {'ok':True}

@app.get('/api/requests',dependencies=[Depends(admin)])
def requests(page:int=1,q:str='',state:str='',archived:bool=False):
    page=max(1,min(page,100000))
    where="(r.archived_at IS NOT NULL)=%s AND (%s='' OR r.status=%s OR (%s='cancelled' AND coalesce(j.state,r.job_record_state)='cancelled') OR (%s='job_deleted' AND r.job_id IS NULL AND r.job_record_state<>'')) AND (r.payload->>'title' ILIKE %s OR r.require_key ILIKE %s)"
    args=(archived,state,state,state,state,'%'+q[:200]+'%','%'+q[:200]+'%')
    with db.tx() as c:
        rows=c.execute("SELECT r.require_key,r.job_id,r.revision,r.status,r.updated_at,r.archived_at,r.job_record_state,r.job_record_id,r.payload->>'title' AS title,r.payload->>'dispatch_note' AS dispatch_note,j.state AS task_state,j.archived_at AS task_archived_at,j.cancel_requested,coalesce(j.context->>'dispatch_hold','false')='true' AS awaiting_dispatch FROM requests r LEFT JOIN jobs j ON j.id=r.job_id WHERE "+where+' ORDER BY r.updated_at DESC LIMIT 30 OFFSET %s',args+((page-1)*30,)).fetchall()
        total=c.execute('SELECT count(*) AS n FROM requests r LEFT JOIN jobs j ON j.id=r.job_id WHERE '+where,args).fetchone()['n']
    return {'items':rows,'total':total,'page':page,'page_size':30}

@app.post('/api/requests/{key}/archive',dependencies=[Depends(admin)])
def archive_request_record(key:str):
    with db.tx() as c:
        row=c.execute('SELECT r.*,j.state AS task_state,j.cancel_requested FROM requests r LEFT JOIN jobs j ON j.id=r.job_id WHERE require_key=%s FOR UPDATE OF r',(key,)).fetchone()
        if not row:raise HTTPException(404,'求片同步记录不存在')
        if row['task_state'] and row['task_state'] not in workflow.TERMINAL:raise HTTPException(409,'请先取消或结束关联任务，再删除同步记录')
        if not row['task_state'] and row['status'] in ('accepted','downloading') and not row['job_record_state']:raise HTTPException(409,'该求片仍在活动队列，请先在用户管理系统结束请求')
        c.execute('UPDATE requests SET archived_at=now() WHERE require_key=%s',(key,))
        db.audit('request_archive','已删除同步页记录；原用户求片、已入库媒体和执行回执保留，可恢复',key,conn=c)
    return {'ok':True}

@app.post('/api/requests/{key}/restore',dependencies=[Depends(admin)])
def restore_request_record(key:str):
    with db.tx() as c:
        if not c.execute('UPDATE requests SET archived_at=NULL WHERE require_key=%s RETURNING require_key',(key,)).fetchone():raise HTTPException(404,'求片同步记录不存在')
        db.audit('request_restore','已恢复求片同步记录，不重新下单',key,conn=c)
    return {'ok':True}

@app.get('/api/resources',dependencies=[Depends(admin)])
def resources(page:int=1,status:str='all',category:str='',q:str=''):
    with db.tx() as c:
        where="r.retired_at IS NULL AND (%s='all' OR (%s='pending' AND r.emby_item_id='') OR (%s='unmatched' AND NOT (r.identity ? 'media_id')) OR (%s='imported' AND r.emby_item_id<>'')) AND (%s='' OR coalesce(r.identity->>'category',r.labels->>'category')=%s) AND (r.path ILIKE %s OR r.identity::text ILIKE %s OR r.labels->>'title' ILIKE %s)"
        args=(status,status,status,status,category,category,*(['%'+q[:200]+'%']*3))
        rows=c.execute('SELECT r.*,c.name AS account FROM resources r LEFT JOIN connectors c ON c.id=r.connector_id WHERE '+where+' ORDER BY r.updated_at DESC LIMIT 30 OFFSET %s',args+((max(1,min(page,10000))-1)*30,)).fetchall()
        total=c.execute('SELECT count(*) AS n FROM resources r WHERE '+where,args).fetchone()['n']
    for row in rows:
        folder=row['labels'].get('metadata_path')
        if folder:
            try:
                path=local_path(Path(folder)/'artwork.json',[config.ROOT/'metadata'])
                if path.stat().st_size<64000:row['artwork']={k:v.get('source','') for k,v in json.loads(path.read_text()).items()}
            except (OSError,ValueError,GuardError):pass
    return {'items':rows,'total':total,'page':page,'page_size':30}

class ImportFile(BaseModel):
    path:str=Field(max_length=2048)
    identity:dict
    title:str=Field(min_length=1,max_length=250)

@app.post('/api/resources/import-local',dependencies=[Depends(admin)])
def import_local(body:ImportFile):
    p=local_path(body.path,[config.ROOT/'downloads',config.ROOT/'library',config.ROOT/'staging'])
    if p.suffix.lower() not in media.VIDEO:
        raise HTTPException(400,'不是支持的视频文件')
    job=workflow.create_job(body.title,body.identity)
    if job['state'] not in ('searching','blocked'):
        raise HTTPException(409,'同媒体已有任务，请等待或取消后重试')
    ctx=job['context'] | {'manual_files':[{'name':p.name,'path':str(p),'size':p.stat().st_size}]}
    with db.tx() as c:
        c.execute("UPDATE jobs SET context=%s,state='searching',next_run=now(),last_error='' WHERE id=%s",(Jsonb(ctx),job['id']))
    return {'ok':True,'id':job['id']}

class Match(BaseModel):
    identity:dict

@app.post('/api/resources/{rid}/match',dependencies=[Depends(admin)])
def match(rid:uuid.UUID,body:Match):
    if not media.valid_identity(body.identity):
        raise HTTPException(400,'请指定有效 TMDB/TVDB 编号')
    body.identity=media.normalize_identity(body.identity)
    with db.tx() as c:
        old=c.execute('SELECT * FROM resources WHERE id=%s FOR UPDATE',(rid,)).fetchone()
        if not old:raise HTTPException(404,'资源不存在')
        if old['identity']==body.identity and not old['labels'].get('content_changed'):return {'ok':True,'skipped':True}
        previous={'previous_identity':old['identity'],'previous_emby_item_id':old['emby_item_id'],'manual_identity_changed':True}
        c.execute("UPDATE resources SET identity=%s,asset_key=%s,emby_item_id='',emby_source_id='',verified_at=NULL,labels=(labels-'content_changed'-'automation_snapshot')||%s,mapping_version=mapping_version+1 WHERE id=%s",(Jsonb(body.identity),media.asset_key(body.identity),Jsonb(previous),rid))
        c.execute('DELETE FROM link_cache')
        db.audit('metadata_match','已手工纠正资源身份，旧映射已隔离；请继续刮削入库，原媒体文件保留',rid,conn=c)
    return {'ok':True}

class Rescrape(Job):
    force:bool=True

@app.post('/api/metadata/rescrape',dependencies=[Depends(admin)])
def rescrape(body:Rescrape):
    data=media.metadata(body.identity,body.title,force=body.force)
    with db.tx() as c:
        rows=c.execute("SELECT * FROM resources WHERE available AND identity->>'source'=%s AND identity->>'media_id'=%s ORDER BY updated_at DESC LIMIT 100",(body.identity['source'],str(body.identity['media_id']))).fetchall()
    changed=[];processed=[]
    for resource in rows:
        ident=resource['identity']
        if body.identity.get('media_type')=='tv' and int(ident.get('season') or 1)!=int(body.identity.get('season') or 1):continue
        if body.identity.get('episode') and int(ident.get('episode') or 0)!=int(body.identity['episode']):continue
        if 'metadata_links' in body.identity:
            ident=ident|{'metadata_links':body.identity['metadata_links']}
            with db.tx() as c:c.execute('UPDATE resources SET identity=%s WHERE id=%s',(Jsonb(ident),resource['id']))
            resource['identity']=ident
        entry=workflow.resource_entry(resource)
        entry['name']=media.entry_name(entry['name'],ident,data['_title'])
        changed.extend(media.organize({'id':resource['id'],'title':data['_title'],'identity':ident},[entry],data))
        processed.append(resource)
    if changed:
        rows_emby=db.connectors('emby')
        if rows_emby:
            client=adapter(rows_emby[0]);client.changed([p.replace(str(config.ROOT/'library'),'/media/jianwei') for p in changed])
            for rid in {r['emby_item_id'] for r in processed if r['emby_item_id']}:
                client.api('POST','/Items/'+rid+'/Refresh',params={'Recursive':'false','MetadataRefreshMode':'FullRefresh','ImageRefreshMode':'Default','ReplaceAllMetadata':'false','ReplaceAllImages':'false'})
            from . import artwork
            files=[workflow.resource_entry(r) for r in processed]
            for parent in client.find(body.identity|{'episode':None}):
                artwork.sync(client,parent['Id'],body.identity,files,data,force=True)
    return {'ok':True,'title':data['_title'],'organized_files':len(changed)}

class Subscription(Job):
    enabled:bool=False
    interval_seconds:int=Field(default=900,ge=600,le=604800)

from . import subscription_dispatch
subscription_dispatch.install(app,admin)

@app.get('/api/subscriptions',dependencies=[Depends(admin)])
def subscriptions(page:int=1,q:str='',state:str='',archived:bool=False):
    page=max(1,min(page,100000));where="(archived_at IS NOT NULL)=%s AND (title ILIKE %s OR identity::text ILIKE %s) AND (%s='' OR enabled=%s)";args=(archived,'%'+q[:200]+'%','%'+q[:200]+'%',state,state=='enabled')
    with db.tx() as c:
        rows=c.execute('SELECT * FROM subscriptions WHERE '+where+' ORDER BY created_at DESC LIMIT 30 OFFSET %s',args+((page-1)*30,)).fetchall()
        total=c.execute('SELECT count(*) AS n FROM subscriptions WHERE '+where,args).fetchone()['n']
    return {'items':rows,'total':total,'page':page,'page_size':30}

@app.put('/api/subscriptions/{sid}',dependencies=[Depends(admin)])
def subscription(sid:uuid.UUID,body:Subscription):
    from .operations import storage_policy
    body.policy=storage_policy(body.policy)
    if not 3600<=int(body.policy.get("api_interval_seconds",21600))<=604800:raise HTTPException(400,"令牌检索间隔支持1小时至7天")
    if body.identity.get('source') not in ('tmdb','tvdb') or body.identity.get('media_type') not in ('tv','series'):
        raise HTTPException(400,'自动追新使用 TMDB / TVDB 影视身份；辅助资料请先匹配影视编号')
    if int(body.identity.get('media_id',0))<=0 or not 0<=int(body.identity.get('season',0))<=1000:
        raise HTTPException(400,'请输入有效剧集编号，季数留空表示所有已播季')
    if body.policy.get('subscription_mode')=='collection':
        low=int(body.identity.get('episode_start') or 0);high=int(body.identity.get('episode_end') or 0)
        if not body.identity.get('season') or not 1<=low<=high<=10000 or high-low>=2000:raise HTTPException(400,'合集订阅需要明确季数及有效起止集数，一次最多2000集')
        body.policy['collection_only']=True
    with db.tx() as c:
        from .subscription_plan import edit_policy
        old=c.execute('SELECT * FROM subscriptions WHERE id=%s FOR UPDATE',(sid,)).fetchone()
        body.policy=edit_policy(old,body.identity,body.policy)
        c.execute('INSERT INTO subscriptions(id,title,identity,policy,enabled,interval_seconds) VALUES(%s,%s,%s,%s,%s,%s) ON CONFLICT(id) DO UPDATE SET title=excluded.title,identity=excluded.identity,policy=excluded.policy,enabled=excluded.enabled,interval_seconds=excluded.interval_seconds,next_run=now(),revision=subscriptions.revision+1',
                  (sid,body.title,Jsonb(body.identity),Jsonb(body.policy),body.enabled,body.interval_seconds))
    return {'ok':True}

@app.post('/api/subscriptions/{sid}/{operation}',dependencies=[Depends(admin)])
def subscription_action(sid:uuid.UUID,operation:str):
    with db.tx() as c:
        row=c.execute('SELECT * FROM subscriptions WHERE id=%s FOR UPDATE',(sid,)).fetchone()
        if not row:
            raise HTTPException(404,'订阅不存在')
        if row['archived_at'] and operation!='restore':raise HTTPException(409,'请先恢复回收站中的订阅')
        if operation=='check':
            c.execute('UPDATE subscriptions SET manual_requested=true,next_run=now() WHERE id=%s',(sid,))
        elif operation in ('pause','resume'):
            c.execute('UPDATE subscriptions SET enabled=%s,manual_requested=false,next_run=now(),revision=revision+1 WHERE id=%s',(operation=='resume',sid))
        elif operation in ('archive','restore'):
            c.execute('UPDATE subscriptions SET archived_at='+('now()' if operation=='archive' else 'NULL')+',enabled=false,manual_requested=false,revision=revision+1 WHERE id=%s',(sid,))
        else:
            raise HTTPException(400,'未知订阅操作')
        db.audit('subscription','已提交订阅操作：'+operation,sid,conn=c)
    return {'ok':True,'message':'已排队检查；全局调度暂停时仅检查已播集数，下载等待恢复'}

@app.get('/api/sync/status',dependencies=[Depends(admin)])
def sync_status():
    from . import sync
    dispatch=sync.dispatch_policy()
    rows=db.connectors('twilight')
    if not rows:
        return {'configured':False,'dispatch_policy':dispatch}
    try:
        info=adapter(rows[0]).api('GET','/api/v2/integrations/media-worker')
        return {'configured':True,**info,'dispatch_policy':dispatch}
    except Exception as e:
        return {'configured':True,'error':redacted_error(e),'upgrade_required':True,'dispatch_policy':dispatch}

@app.post('/api/sync/renew',dependencies=[Depends(admin)])
def renew_worker(body:Login):
    rows=db.connectors('twilight')
    if not rows:
        raise HTTPException(409,'尚未配置同步连接')
    try:
        result=adapter(rows[0]).api('POST','/api/v2/integrations/media-worker/renew',json={'password':body.password},credential_confirmation=True)
    except ConfirmationRejected as e:
        raise HTTPException(403,e.safe_message) from e
    except Exception as e:
        raise HTTPException(400,'续期未完成，请确认原后台已更新、密钥仍有效、原管理员密码正确') from e
    db.audit('credential_renewal','求片工作器密钥已续期，权限仍为 media:sync；不保存管理员密码')
    return result

@app.get('/api/audit',dependencies=[Depends(admin)])
def audit(page:int=1):
    with db.tx() as c:
        return {'items':c.execute('SELECT * FROM audit ORDER BY id DESC LIMIT 50 OFFSET %s',((max(1,min(page,10000))-1)*50,)).fetchall()}

@app.get('/api/settings',dependencies=[Depends(admin)])
def settings():
    return {'system':db.system(),'policy':config.DEFAULT_POLICY | db.setting('policy',{}),
            'domain':db.setting('domain',{'domain':'','enabled':False}),
            'gateway_bound':bool(db.setting('gateway_secret')),'sync_limits':db.setting('sync_limits',{})}

class Settings(BaseModel):
    system:dict|None=None
    policy:dict|None=None

@app.put('/api/settings',dependencies=[Depends(admin)])
def settings_save(body:Settings):
    if body.system is not None:
        allowed=set(config.DEFAULT_SYSTEM)
        if not set(body.system)<=allowed:
            raise HTTPException(400,'未知系统设置')
        if 'user_active_quota' in body.system and db.setting('sync_limits'):
            raise HTTPException(400,'用户求片限额由用户管理系统统一设置，请在该系统调整')
        if not 30<=int(body.system.get('poll_seconds',60))<=3600 or not 1<=int(body.system.get('user_active_quota',5))<=100:
            raise HTTPException(400,'轮询或配额超出范围')
        db.save_setting('system',db.system() | body.system)
    if body.policy is not None:
        policy=config.DEFAULT_POLICY | db.setting('policy',{}) | body.policy
        if policy['mode'] not in ('local','cloud_direct','upload_then_delete'):
            raise HTTPException(400,'未知存储策略')
        if not all(isinstance(policy.get(k),bool) for k in ['seed_enabled','retain_seeding','delete_after_upload']):
            raise HTTPException(400,'保种、保留源与清理开关必须为布尔值')
        if policy['mode']=='upload_then_delete':policy['delete_after_upload']=True
        if not 1<=float(policy['max_size_gb'])<=10000 or not 5<=float(policy['min_free_gb'])<=100000:
            raise HTTPException(400,'容量设置超出范围')
        if not 1<=int(policy.get('max_active',1))<=4 or not 1<=float(policy.get('local_max_file_gb',100))<=10000:
            raise HTTPException(400,'本地任务并发支持1–4，单文件预算支持1–10000GB；实际仍受SSD准入限制')
        from .operations import storage_policy
        db.save_setting('policy',storage_policy(policy))
        from .automation import settings as automation_settings
        db.save_setting('automation',automation_settings()|{'max_downloads':int(policy['max_active'])})
    db.audit('config','系统调度与存储策略已保存')
    return {'ok':True}

def control(action,body=None):
    path=os.getenv('JW_CONTROL_SOCKET','/run/jianwei/control.sock')
    key_path=Path('/run/jianwei/control.key')
    if not key_path.exists():
        raise HTTPException(503,'主机管理通道缺少控制密钥，请检查主机服务启动与本机目录挂载')
    try:
        with httpx.Client(transport=httpx.HTTPTransport(uds=path),timeout=30) as client:
            response=client.post('http://localhost/action',headers={'X-Control-Key':key_path.read_text().strip()},json={'action':action,'body':body or {}})
            if response.status_code!=200:
                raise HTTPException(400,'主机操作未完成，请查看系统更新状态')
            return response.json()
    except httpx.TransportError:
        raise HTTPException(503,'主机管理通道暂不可用，请检查主机服务与本机套接字挂载') from None

@app.get('/api/system/status',dependencies=[Depends(admin)])
def host_status():
    return control('status')

class HostAction(BaseModel):
    action:str
    body:dict=Field(default_factory=dict)

@app.post('/api/system/action',dependencies=[Depends(admin)])
def host_action(body:HostAction):
    if body.action not in ('check','upgrade','backup','rollback','domain_apply','domain_disable','certificate_renew','certificate_delete','credentials','storage_policy','storage_cleanup'):
        raise HTTPException(400,'未开放的主机操作')
    result=control(body.action,body.body)
    db.audit('host_action','已提交主机操作：'+body.action)
    if body.action=='domain_apply':
        db.save_setting('domain',{'domain':body.body.get('domain',''),'enabled':True})
    elif body.action=='domain_disable':
        value=db.setting('domain',{}) | {'enabled':False}
        db.save_setting('domain',value)
    return result

from . import management
management.install(app,admin)
from . import batch,recognition
batch.install(app,admin,subscription_action)
recognition.install(app,admin)

app.mount('/static',StaticFiles(directory=Path(__file__).with_name('static')),name='static')

@app.get('/')
def index():
    return FileResponse(Path(__file__).with_name('static')/'index.html')

from . import automation
automation.install(app,admin)
from . import cloud_login,playback_settings
cloud_login.install(app,admin)
playback_settings.install(app,admin)
from . import drive_capabilities
drive_capabilities.install(app,admin)
from . import site_catalog
site_catalog.install(app,admin)
from . import request_dispatch
request_dispatch.install(app,admin)
from . import tv_playback
tv_playback.install(app,admin)

from .request_guard import BoundedBody
app.add_middleware(BoundedBody)

from . import storage_inspection
storage_inspection.install(app,admin)
from . import share_intake
share_intake.install(app,admin)

from . import recovery
recovery.install(app,admin)

from . import library_routes
library_routes.install(app,admin)

from . import account_pool
account_pool.install(app,admin)

from . import subtitles
subtitles.install(app,admin)

from . import share_mirrors
share_mirrors.install(app,admin)
from . import copy_capabilities
copy_capabilities.install(app,admin)
