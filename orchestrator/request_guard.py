"""Bounded bodies and persistent, authenticated operator action budgets."""
import asyncio
import hashlib
import time
import uuid
from fastapi import HTTPException
from starlette.responses import JSONResponse
from . import db

MAX_BODY=131072

def admit(request,principal):
    if not request.url.path.startswith('/api/'):return
    write=request.method not in ('GET','HEAD','OPTIONS')
    key='admin-budget:'+hashlib.sha256(principal.encode()).hexdigest()+('w' if write else 'r')
    with db.tx() as c:
        row=c.execute("INSERT INTO rate_limits(key,count,reset_at) VALUES(%s,1,now()+interval '1 minute') ON CONFLICT(key) DO UPDATE SET count=CASE WHEN rate_limits.reset_at<now() THEN 1 ELSE rate_limits.count+1 END,reset_at=CASE WHEN rate_limits.reset_at<now() THEN excluded.reset_at ELSE rate_limits.reset_at END RETURNING count",(key,)).fetchone()
    if row['count']>(240 if write else 600):raise HTTPException(429,'操作频率过高，请稍后重试',headers={'Retry-After':'60'})
    path=request.url.path
    expensive=write and (path.startswith(('/api/cloud/','/api/downloads/')) or path.endswith(('/test','/probe','/check','/refresh','/scan','/search','/cleanup')) or path=='/api/sync/now')
    if not expensive:return
    # A different request body, new session or Mini App entry cannot create a
    # second concurrent operation against the same resource and action.
    operation='action:'+request.method+':'+path
    if path.startswith('/api/downloads/') and path.count('/')>=5:operation='action:download:'+path.rsplit('/',1)[0]
    owner=str(uuid.uuid4())
    with db.tx() as c:
        c.execute('DELETE FROM operation_leases WHERE expires_at<now()')
        row=c.execute("INSERT INTO operation_leases(key,owner,expires_at) VALUES(%s,%s,now()+interval '3 minutes') ON CONFLICT(key) DO UPDATE SET owner=excluded.owner,expires_at=excluded.expires_at WHERE operation_leases.expires_at<now() RETURNING owner",(operation,owner)).fetchone()
    if not row:raise HTTPException(429,'此操作正在执行，请等待结果，勿重复点击',headers={'Retry-After':'3'})
    request.state.operation_lease=(operation,owner)

def release(lease,immediate=False):
    with db.tx() as c:
        if immediate:c.execute('DELETE FROM operation_leases WHERE key=%s AND owner=%s',lease)
        else:c.execute("UPDATE operation_leases SET expires_at=least(expires_at,now()+interval '2 seconds') WHERE key=%s AND owner=%s",lease)

class BoundedBody:
    def __init__(self,app):self.app=app
    async def __call__(self,scope,receive,send):
        if scope['type']!='http':return await self.app(scope,receive,send)
        headers=dict(scope.get('headers',[]));body=bytearray();deadline=time.monotonic()+15
        async def reject(status,message):
            await JSONResponse({'detail':message},status,headers={'Cache-Control':'no-store','X-Content-Type-Options':'nosniff'})(scope,receive,send)
        if b'content-length' in headers:
            try:declared=int(headers[b'content-length'])
            except ValueError:return await reject(400,'无效请求长度')
            if declared<0:return await reject(400,'无效请求长度')
            if declared>MAX_BODY:return await reject(413,'请求内容过大')
        while True:
            try:message=await asyncio.wait_for(receive(),max(.001,deadline-time.monotonic()))
            except TimeoutError:return await reject(408,'请求正文接收超时')
            if message['type']=='http.disconnect':return
            chunk=message.get('body',b'')
            if len(body)+len(chunk)>MAX_BODY:return await reject(413,'请求内容过大')
            body.extend(chunk)
            if not message.get('more_body'):break
        supplied=False
        async def replay():
            nonlocal supplied
            if not supplied:
                supplied=True
                return {'type':'http.request','body':bytes(body),'more_body':False}
            return await receive()
        status=500
        async def forward(message):
            nonlocal status
            if message['type']=='http.response.start':status=message['status']
            await send(message)
        try:await self.app(scope,replay,forward)
        finally:
            lease=scope.get('state',{}).get('operation_lease')
            if lease:
                # OAuth has its own persistent exchange/poll state machine.
                # Validation corrections and a completed result can be read
                # immediately without exchanging a second provider credential.
                immediate=scope['path'].startswith('/api/cloud/oauth/') and (status>=400 or not scope['path'].endswith('/start'))
                try:await asyncio.to_thread(release,lease,immediate)
                except Exception:pass  # An unavailable DB leaves a bounded TTL.
