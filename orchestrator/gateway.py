"""独立请求级择盘网关；鉴权与真实播放回传归旧后台。"""
import hashlib
import mimetypes
import hmac
import time
import uuid
from contextlib import asynccontextmanager
from urllib.parse import urlsplit,urljoin

import httpx
from fastapi import FastAPI, Header, HTTPException, Request
from fastapi.responses import RedirectResponse,Response
from pydantic import BaseModel, Field
from psycopg.types.json import Jsonb
from . import config, db
from .adapters import OpenList, UpstreamError, Deferred,DirectFileDenied
from .security import digest, endpoint, seal, unseal
from . import stream_proxy,drive_capabilities

def shared_secret():
    return unseal(db.setting('gateway_secret','')).get('token','')

@asynccontextmanager
async def lifespan(app):
    db.migrate()
    yield

app=FastAPI(title='见微播放调度网关',docs_url=None,redoc_url=None,openapi_url=None,lifespan=lifespan)

class Resolve(BaseModel):
    emby_item_id: str=Field(min_length=1,max_length=100,pattern=r'^[A-Za-z0-9_-]+$')
    ua: str=Field(default='',max_length=1000)
    ip: str=Field(default='',max_length=100)
    method: str=Field(default='GET',pattern=r'^(GET|HEAD)$')
    viewer: str=Field(default='',max_length=64,pattern=r'^[a-f0-9]*$')
    media_source_id:str=Field(default='',max_length=100,pattern=r'^[A-Za-z0-9_-]*$')

def reserve(connector,item_id,viewer,media_source_id='',resource_id=None):
    """同账号事务串行分配；API 并发和实际播放槽位分别计算。"""
    with db.tx() as c:
        account=c.execute('SELECT config,enabled,circuit_until FROM connectors WHERE id=%s FOR UPDATE',(connector,)).fetchone()
        # choose() may hold a snapshot taken just before an administrator starts
        # removing an account. Check the locked current row before leasing it.
        if not account or not account['enabled'] or account['config'].get('deleting') or account['config'].get('deleted'):
            return False
        if account['circuit_until'] and account['circuit_until'].timestamp()>time.time():return False
        if resource_id and not c.execute('SELECT 1 FROM resources WHERE id=%s AND connector_id=%s AND available AND retired_at IS NULL AND (expires_at IS NULL OR expires_at>now()) FOR UPDATE',(resource_id,connector)).fetchone():return False
        cfg=account['config']
        own=c.execute('SELECT * FROM playback_leases WHERE viewer=%s AND item_id=%s FOR UPDATE',(viewer,item_id)).fetchone()
        live=own and str(own['connector_id'])==str(connector) and own['media_source_id']==media_source_id and own['expires_at']>c.execute('SELECT now() AS n').fetchone()['n']
        if live:
            c.execute("UPDATE playback_leases SET expires_at=greatest(expires_at,now()+interval '90 seconds'),updated_at=now() WHERE viewer=%s AND item_id=%s",(viewer,item_id))
            return True
        # Switching a player before a start event must not leave its previous
        # unconfirmed URL occupying the only account slot for ninety seconds.
        # Leases backed by actual playback events remain authoritative.
        c.execute("DELETE FROM playback_leases WHERE connector_id=%s AND viewer=%s AND item_id<>%s AND state='reserved'",(connector,viewer,item_id))
        active=c.execute("SELECT (SELECT count(*) FROM playback_leases WHERE connector_id=%s AND expires_at>now())+(SELECT count(*) FROM account_leases WHERE connector_id=%s AND (scope='download' OR scope LIKE 'probe:%%') AND expires_at>now()) AS n",(connector,connector)).fetchone()['n']
        starts=c.execute("SELECT count(*) AS n FROM playback_starts WHERE connector_id=%s AND created_at>now()-%s*interval '1 second'",(connector,int(cfg.get('play_window_seconds',60)))).fetchone()['n']
        capacity=max(1,int(cfg.get('play_max_concurrent',2))-int(cfg.get('play_reserved_slots',0)))
        if active>=capacity or starts>=int(cfg.get('play_max_starts',10)):
            return False
        c.execute("INSERT INTO playback_leases(viewer,item_id,connector_id,media_source_id,expires_at) VALUES(%s,%s,%s,%s,now()+interval '90 seconds') ON CONFLICT(viewer,item_id) DO UPDATE SET connector_id=excluded.connector_id,media_source_id=excluded.media_source_id,state='reserved',created_at=now(),updated_at=now(),expires_at=excluded.expires_at",(viewer,item_id,connector,media_source_id))
        c.execute('INSERT INTO playback_starts(connector_id,item_id) VALUES(%s,%s)',(connector,item_id))
        return True

def release(connector,item_id,viewer):
    with db.tx() as c:
        # A failed new link must not erase a lease backed by real Emby playing
        # events. Existing transfers are released by stop events or expiry.
        c.execute("DELETE FROM playback_leases WHERE connector_id=%s AND item_id=%s AND viewer=%s AND state='reserved'",(connector,item_id,viewer))

def verified_direct_url(target,ua):
    """Resolve a bounded CDN chain without sending account credentials."""
    with httpx.Client(timeout=12,follow_redirects=False,trust_env=False) as client:
        for _ in range(4):
            if urlsplit(target).scheme!='https':raise UpstreamError('直链跳转不是HTTPS')
            endpoint(target)
            with client.stream('GET',target,headers={'User-Agent':ua,'Range':'bytes=0-0','Accept-Encoding':'identity'}) as response:
                if response.status_code in (301,302,303,307,308):
                    if not response.headers.get('location'):raise UpstreamError('直链缺少跳转地址')
                    target=urljoin(target,response.headers['location']);continue
                if response.status_code in (401,403):raise DirectFileDenied(response.status_code)
                if response.status_code not in (200,206):raise UpstreamError('候选直链探测失败',response.status_code,120)
                kind=response.headers.get('content-type','').lower()
                if any(t in kind for t in ('text/html','application/json','mpegurl')) or not next(response.iter_bytes(chunk_size=1),b''):
                    raise UpstreamError('候选链接不是有效的原文件字节流')
                return target
    raise UpstreamError('网盘直链跳转次数超过限制')

def choose(item_id,ua,ip,viewer='',enforce=True,media_source_id='',delivery=False,method='GET',connector_id=None):
    from .tv_playback import only_proxy
    redirect_only=bool(db.setting('gateway_policy',{}).get('redirect_only'))
    viewer=viewer or digest(ip+'\0'+ua)
    with db.tx() as c:
        rows=c.execute("SELECT r.*,c.config,c.secret,c.health,c.failures,c.enabled,c.circuit_until FROM resources r JOIN connectors c ON c.id=r.connector_id WHERE r.emby_item_id=%s AND (%s='' OR r.emby_source_id=%s) AND r.available AND r.retired_at IS NULL AND (r.expires_at IS NULL OR r.expires_at>now()) AND c.enabled AND (c.circuit_until IS NULL OR c.circuit_until<now()) ORDER BY c.failures,r.mapping_version DESC LIMIT 20",(item_id,media_source_id,media_source_id)).fetchall()
    if connector_id is not None:rows=[r for r in rows if r['connector_id']==connector_id]
    if not media_source_id and any(r['labels'].get('primary_source') for r in rows):
        rows=[r for r in rows if r['labels'].get('primary_source')]
    candidates=[]
    with db.tx() as c:sticky=c.execute('SELECT connector_id FROM playback_leases WHERE item_id=%s AND viewer=%s AND expires_at>now()',(item_id,viewer)).fetchone()
    for row in rows:
        if row['config'].get('playback_helper_for'):continue
        policy=drive_capabilities.mode(row['config'])
        direct=policy in ('direct','auto') and row['config'].get('redirect_compatible',False) and not only_proxy(row['config']) and row['health'].get('direct_backoff_until',0)<=time.time()
        proxy=delivery and not redirect_only and policy in ('proxy','auto') and row['config'].get('stream_proxy_enabled',False)
        if not direct and not proxy:continue
        with db.tx() as c:
            count=c.execute("SELECT (SELECT count(*) FROM playback_leases WHERE connector_id=%s AND expires_at>now())+(SELECT count(*) FROM account_leases WHERE connector_id=%s AND (scope='download' OR scope LIKE 'probe:%%') AND expires_at>now()) AS n",(row['connector_id'],row['connector_id'])).fetchone()['n']
        capacity=max(1,int(row['config'].get('play_max_concurrent',2))-int(row['config'].get('play_reserved_slots',0)))
        weight=float(row['config'].get('weight',1))/(1+4*count/capacity+row['failures']*3+row['health'].get('latency_ms',0)/1000)
        for mode in (['redirect'] if direct else [])+(['proxy'] if proxy else []):
            # Delivery class precedes affinity: a sticky proxy must never win
            # over a healthy direct replica on another account.
            candidates.append(((mode=='redirect',bool(sticky and sticky['connector_id']==row['connector_id']),weight),row,mode))
    candidates.sort(key=lambda x:x[0],reverse=True)
    capacity=False;denied=False
    viewer=viewer or digest(ip+'\0'+ua)
    for _,r,mode in candidates:
        if method=='HEAD' and mode=='redirect' and r['config'].get('head_compat') and r['size']>0:
            return {'mode':'metadata','size':r['size'],'content_type':mimetypes.guess_type(r['path'])[0] or 'application/octet-stream'}
        if enforce and not reserve(r['connector_id'],item_id,viewer,r['emby_source_id'],r['id']):
            capacity=True
            continue
        # 缓存隔离至账号、资源、UA、客户端 IP 和映射版本。
        key=digest(str(r['id'])+'\0'+viewer+'\0'+ua+'\0'+ip+'\0'+str(r['mapping_version'])+'\0'+mode)
        def result(value):
            if not delivery:return value['url']
            if mode=='redirect':return {'mode':'redirect','url':value['url'],'ttl':30}
            ticket=value|{'mode':'proxy','expires':int(time.time())+180,'viewer':viewer,'ua':ua,'ip':ip,'resource':str(r['id']),'connector':str(r['connector_id']),'mapping_version':r['mapping_version'],'item':item_id,'system_probe':not enforce}
            return {'mode':'proxy','ticket':seal(ticket),'ttl':30}
        with db.tx() as c:
            # 数据库事务锁实现跨工作进程 singleflight；缓存前始终由旧后台鉴权。
            c.execute('SELECT pg_advisory_xact_lock(hashtextextended(%s,1))',(key,))
            cached=c.execute('SELECT ciphertext FROM link_cache WHERE cache_key=%s AND expires_at>now()',(key,)).fetchone()
            if cached:
                cached_value=unseal(cached['ciphertext'])
                if cached_value.get('direct_denied'):
                    denied=True
                    if enforce:release(r['connector_id'],item_id,viewer)
                    continue
                return result(cached_value)
            connector={'id':r['connector_id'],'kind':'openlist','config':r['config'],'secret':r['secret']}
            try:
                if mode=='proxy':value=OpenList(connector).proxy_link(r['path'],ua,priority=enforce)
                else:
                    target=OpenList(connector).link(r['path'],ua,priority=enforce)
                    value={'url':verified_direct_url(target,ua)}
                ttl=min(90,max(5,int(r['config'].get('link_ttl',30))))
                c.execute("INSERT INTO link_cache(cache_key,connector_id,ciphertext,expires_at,mapping_version) VALUES(%s,%s,%s,now()+%s*interval '1 second',%s) ON CONFLICT(cache_key) DO UPDATE SET ciphertext=excluded.ciphertext,expires_at=excluded.expires_at,mapping_version=excluded.mapping_version",(key,r['connector_id'],seal(value),ttl,r['mapping_version']))
                c.execute('UPDATE resources SET verified_at=now() WHERE id=%s',(r['id'],))
                db.audit('resolve','已签发播放引用；实际播放以 Emby 事件为准',r['id'],{'account':str(r['connector_id']),'mode':mode},conn=c)
                return result(value)
            except Exception as e:
                auto_fallback=mode=='redirect' and delivery and drive_capabilities.mode(r['config'])=='auto' and r['config'].get('stream_proxy_enabled') and not isinstance(e,Deferred) and getattr(e,'status',0) not in (401,403,429)
                if enforce and not auto_fallback:
                    release(r['connector_id'],item_id,viewer)
                if isinstance(e,Deferred):
                    capacity=True
                    continue
                if isinstance(e,DirectFileDenied):
                    denied=True
                    c.execute("INSERT INTO link_cache(cache_key,connector_id,ciphertext,expires_at,mapping_version) VALUES(%s,%s,%s,now()+interval '60 seconds',%s) ON CONFLICT(cache_key) DO UPDATE SET ciphertext=excluded.ciphertext,expires_at=excluded.expires_at",(key,r['connector_id'],seal({'direct_denied':True}),r['mapping_version']))
                    db.audit('gateway_file_denied',e.safe_message+'；仅此资源与客户端缓存短暂退避，继续选择等价副本',r['id'],conn=c)
                    continue
                if auto_fallback:
                    c.execute('UPDATE connectors SET health=health||%s WHERE id=%s',(Jsonb({'direct_backoff_until':int(time.time())+120}),r['connector_id']))
                    db.audit('gateway_proxy_fallback','该账号直链暂不可用，按已开启策略尝试VPS代理；不发送网盘授权头到客户端',r['id'],conn=c)
                    continue
                c.execute("UPDATE connectors SET failures=failures+1,circuit_until=now()+interval '120 seconds' WHERE id=%s",(r['connector_id'],))
                c.execute('DELETE FROM link_cache WHERE connector_id=%s',(r['connector_id'],))
                db.audit('gateway_failover','候选直链不可用，尝试健康副本',r['id'],conn=c)
    if denied:raise HTTPException(424,'网盘拒绝此文件的原文件直链权限，请检查会员、授权或切换已验证副本；未使用VPS视频代理')
    if capacity:
        raise HTTPException(429,'健康账号的播放槽位已满，请稍后重试',headers={'Retry-After':'10'})
    if rows and not candidates:
        raise HTTPException(409,'当前没有可用302副本；全局仅302策略已关闭VPS视频代理' if redirect_only else '当前副本没有已验证302能力，且未开启流式代理；请配置代理或使用兼容副本/本地留存')
    raise HTTPException(404,'没有已验证可用于 302 的健康副本')

@app.get('/health')
def health():
    with db.tx() as c:
        c.execute('SELECT 1')
    return {'ok':True,'version':config.VERSION,'role':'gateway'}

@app.post('/internal/resolve')
def resolve(body:Resolve,x_jw_resolver:str=Header(default='')):
    secret=shared_secret()
    if len(secret)<32 or not hmac.compare_digest(secret,x_jw_resolver):
        raise HTTPException(403,'内部网关验证失败')
    return choose(body.emby_item_id,body.ua,body.ip,body.viewer,body.method!='HEAD',body.media_source_id,delivery=True,method=body.method)

@app.post('/internal/proxy')
def proxy(body:stream_proxy.Request,x_jw_resolver:str=Header(default='')):
    secret=shared_secret()
    if len(secret)<32 or not hmac.compare_digest(secret,x_jw_resolver):raise HTTPException(403,'内部网关验证失败')
    return stream_proxy.response(body)

class PlaybackEvent(BaseModel):
    viewer:str=Field(min_length=32,max_length=64,pattern=r'^[a-f0-9]+$')
    item_id:str=Field(min_length=1,max_length=100,pattern=r'^[A-Za-z0-9_-]+$')
    event:str=Field(pattern=r'^(start|progress|stop)$')

@app.post('/internal/playback')
def playback(body:PlaybackEvent,x_jw_resolver:str=Header(default='')):
    secret=shared_secret()
    if len(secret)<32 or not hmac.compare_digest(secret,x_jw_resolver):
        raise HTTPException(403,'内部网关验证失败')
    with db.tx() as c:
        if body.event=='stop':
            c.execute('DELETE FROM playback_leases WHERE viewer=%s AND item_id=%s',(body.viewer,body.item_id))
        else:
            c.execute("UPDATE playback_leases SET state='playing',updated_at=now(),expires_at=now()+interval '180 seconds' WHERE viewer=%s AND item_id=%s AND expires_at>now()",(body.viewer,body.item_id))
    return {'ok':True}

class MediaInfo(BaseModel):
    ids:list[str]=Field(max_length=200)

@app.post('/internal/media-info')
def media_info(body:MediaInfo,x_jw_resolver:str=Header(default='')):
    secret=shared_secret()
    if len(secret)<32 or not hmac.compare_digest(secret,x_jw_resolver):
        raise HTTPException(403,'内部网关验证失败')
    with db.tx() as c:
        rows=c.execute("SELECT emby_item_id,emby_source_id,size,path,labels FROM resources WHERE emby_item_id=ANY(%s) AND available AND verified_at IS NOT NULL ORDER BY coalesce((labels->>'primary_source')::boolean,false),mapping_version",(body.ids,)).fetchall()
    items={}
    for r in rows:
        entry={'size':r['size'],'extension':r['path'].rsplit('.',1)[-1].lower(),'labels':r['labels']}
        old=items.setdefault(r['emby_item_id'],{'sources':{}})
        old.update(entry)
        if r['emby_source_id']:old['sources'][r['emby_source_id']]=entry
    return {'items':items}

@app.api_route('/internal/source/{rid}',methods=['GET','HEAD'])
def source(rid:uuid.UUID,request:Request,sig:str=''):
    secret=shared_secret()
    expected=hmac.new(secret.encode(),str(rid).encode(),hashlib.sha256).hexdigest()
    if len(secret)<32 or not hmac.compare_digest(expected,sig):
        raise HTTPException(403,'无效源引用')
    with db.tx() as c:
        row=c.execute("SELECT emby_item_id,emby_source_id,size,path,connector_id FROM resources WHERE available AND retired_at IS NULL AND (expires_at IS NULL OR expires_at>now()) AND (id=%s OR labels->>'strm_anchor'=%s OR labels->>'replica_of'=%s) ORDER BY (id=%s) DESC LIMIT 1",(rid,str(rid),str(rid),rid)).fetchone()
    if not row or not row['emby_item_id']:
        raise HTTPException(503,'资源尚未映射')
    if request.method=='HEAD' and row['size']>0:
        return Response(headers={'Content-Length':str(row['size']),'Content-Type':mimetypes.guess_type(row['path'])[0] or 'application/octet-stream','Accept-Ranges':'bytes','Cache-Control':'no-store'})
    from .probe_guard import require_permission
    require_permission(row)
    ua=request.headers.get('user-agent','');ip=request.client.host
    result=choose(row['emby_item_id'],ua,ip,enforce=False,media_source_id=row['emby_source_id'],delivery=True,connector_id=row['connector_id'])
    if result['mode']=='proxy':
        return stream_proxy.response(stream_proxy.Request(ticket=result['ticket'],method=request.method,range=request.headers.get('range',''),if_range=request.headers.get('if-range',''),viewer=digest(ip+'\0'+ua),ua=ua,ip=ip))
    return RedirectResponse(result['url'],302,
                            headers={'Cache-Control':'no-store'})

@app.api_route('/internal/source/{rid}/{filename}',methods=['GET','HEAD'])
def named_source(rid:uuid.UUID,filename:str,request:Request,sig:str=''):
    # Preserve a real media suffix so Emby can identify the stream container.
    from pathlib import PurePosixPath
    from .media import VIDEO
    if PurePosixPath(filename).suffix.lower() not in VIDEO:
        raise HTTPException(400,'无效媒体文件名')
    return source(rid,request,sig)
