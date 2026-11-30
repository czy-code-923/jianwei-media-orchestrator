"""独立请求级择盘网关；鉴权与真实播放回传归旧后台。"""
import hashlib
import hmac
import time
import uuid
from contextlib import asynccontextmanager
from urllib.parse import urlsplit

import httpx
from fastapi import FastAPI, Header, HTTPException, Request
from fastapi.responses import RedirectResponse
from pydantic import BaseModel, Field
from psycopg.types.json import Jsonb
from . import config, db
from .adapters import OpenList, UpstreamError
from .security import digest, endpoint, seal, unseal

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

def choose(item_id,ua,ip):
    with db.tx() as c:
        rows=c.execute("SELECT r.*,c.config,c.secret,c.health,c.failures,c.enabled,c.circuit_until FROM resources r JOIN connectors c ON c.id=r.connector_id WHERE r.emby_item_id=%s AND r.available AND c.enabled AND (c.circuit_until IS NULL OR c.circuit_until<now()) ORDER BY c.failures,r.mapping_version DESC LIMIT 20",(item_id,)).fetchall()
    candidates=[]
    for row in rows:
        if not row['config'].get('redirect_compatible',False):
            continue
        with db.tx() as c:
            count=c.execute("SELECT count(*) AS n FROM account_leases WHERE connector_id=%s AND scope='playback_hint' AND expires_at>now()",(row['connector_id'],)).fetchone()['n']
        weight=float(row['config'].get('weight',1))/(1+count+row['failures']*3+row['health'].get('latency_ms',0)/1000)
        candidates.append((weight,row))
    candidates.sort(key=lambda x:x[0],reverse=True)
    for _,r in candidates:
        # 缓存隔离至账号、资源、UA、客户端 IP 和映射版本。
        key=digest(str(r['id'])+'\0'+ua+'\0'+ip+'\0'+str(r['mapping_version']))
        with db.tx() as c:
            # 数据库事务锁实现跨工作进程 singleflight；缓存前始终由旧后台鉴权。
            c.execute('SELECT pg_advisory_xact_lock(hashtextextended(%s,1))',(key,))
            cached=c.execute('SELECT ciphertext FROM link_cache WHERE cache_key=%s AND expires_at>now()',(key,)).fetchone()
            if cached:
                return unseal(cached['ciphertext'])['url']
            connector={'id':r['connector_id'],'kind':'openlist','config':r['config'],'secret':r['secret']}
            try:
                target=OpenList(connector).link(r['path'],ua)
                endpoint(target)
                # 仅探测一个字节；流式关闭避免不支持 Range 的服务把整片拉回 VPS。
                with httpx.Client(timeout=12,follow_redirects=False,trust_env=False) as client:
                    with client.stream('GET',target,headers={'User-Agent':ua,'Range':'bytes=0-0'}) as response:
                        if response.status_code not in (200,206):
                            raise UpstreamError('候选直链探测失败',response.status_code,120)
                        next(response.iter_bytes(chunk_size=1),b'')
                ttl=min(90,max(5,int(r['config'].get('link_ttl',30))))
                c.execute("INSERT INTO link_cache(cache_key,connector_id,ciphertext,expires_at,mapping_version) VALUES(%s,%s,%s,now()+%s*interval '1 second',%s) ON CONFLICT(cache_key) DO UPDATE SET ciphertext=excluded.ciphertext,expires_at=excluded.expires_at,mapping_version=excluded.mapping_version",(key,r['connector_id'],seal({'url':target}),ttl,r['mapping_version']))
                c.execute("INSERT INTO account_leases(id,connector_id,scope,expires_at) VALUES(%s,%s,'playback_hint',now()+interval '90 seconds')",(uuid.uuid4(),r['connector_id']))
                c.execute('UPDATE resources SET verified_at=now() WHERE id=%s',(r['id'],))
                db.audit('resolve','已签发直链；实际播放以 Emby 事件为准',r['id'],{'account':str(r['connector_id'])},conn=c)
                return target
            except Exception as e:
                c.execute("UPDATE connectors SET failures=failures+1,circuit_until=now()+interval '120 seconds' WHERE id=%s",(r['connector_id'],))
                c.execute('DELETE FROM link_cache WHERE connector_id=%s',(r['connector_id'],))
                db.audit('gateway_failover','候选直链不可用，尝试健康副本',r['id'],conn=c)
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
    return {'url':choose(body.emby_item_id,body.ua,body.ip),'ttl':30}

@app.api_route('/internal/source/{rid}',methods=['GET','HEAD'])
def source(rid:uuid.UUID,request:Request,sig:str=''):
    secret=shared_secret()
    expected=hmac.new(secret.encode(),str(rid).encode(),hashlib.sha256).hexdigest()
    if len(secret)<32 or not hmac.compare_digest(expected,sig):
        raise HTTPException(403,'无效源引用')
    with db.tx() as c:
        row=c.execute('SELECT emby_item_id FROM resources WHERE id=%s AND available',(rid,)).fetchone()
    if not row or not row['emby_item_id']:
        raise HTTPException(503,'资源尚未映射')
    return RedirectResponse(choose(row['emby_item_id'],request.headers.get('user-agent',''),request.client.host),302,
                            headers={'Cache-Control':'no-store'})

@app.api_route('/internal/source/{rid}/{filename}',methods=['GET','HEAD'])
def named_source(rid:uuid.UUID,filename:str,request:Request,sig:str=''):
    # Preserve a real media suffix so Emby can identify the stream container.
    from pathlib import PurePosixPath
    from .media import VIDEO
    if PurePosixPath(filename).suffix.lower() not in VIDEO:
        raise HTTPException(400,'无效媒体文件名')
    return source(rid,request,sig)
