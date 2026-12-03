"""Bounded private byte relay. Public authorization stays in the user backend."""
import time,uuid,re
import httpx
from fastapi import HTTPException
from fastapi.responses import StreamingResponse,Response
from pydantic import BaseModel,Field
from . import db
from .security import unseal,endpoint

class Request(BaseModel):
    ticket:str=Field(min_length=30,max_length=20000)
    method:str=Field(default='GET',pattern='^(GET|HEAD)$')
    range:str=Field(default='',max_length=100)
    if_range:str=Field(default='',max_length=250)
    viewer:str=Field(default='',max_length=64)
    ua:str=Field(default='',max_length=1000)
    ip:str=Field(default='',max_length=100)

def settings():return {'max_transfers':2,'limit_kib':20480}|db.setting('stream_proxy',{})

def response(body):
    try:ticket=unseal(body.ticket)
    except Exception:raise HTTPException(403,'代理凭证无效')
    if ticket.get('mode')!='proxy' or ticket.get('expires',0)<time.time() or any(ticket.get(k,'')!=getattr(body,k) for k in ('viewer','ua','ip')):raise HTTPException(403,'代理凭证过期或会话不匹配')
    if body.range and not re.fullmatch(r'bytes=(?:\d+-\d*|-\d+)',body.range):raise HTTPException(416,'仅支持单段字节范围')
    lease=uuid.uuid4();cfg=settings()
    with db.tx() as c:
        c.execute('SELECT pg_advisory_xact_lock(67922109)')
        row=c.execute("SELECT c.config,c.enabled,r.available,r.retired_at,r.mapping_version,r.expires_at FROM connectors c JOIN resources r ON r.connector_id=c.id WHERE r.id=%s AND c.id=%s",(ticket['resource'],ticket['connector'])).fetchone()
        if not row or not row['enabled'] or not row['available'] or row['retired_at'] or not row['config'].get('stream_proxy_enabled',False) or row['config'].get('deleting') or row['mapping_version']!=ticket['mapping_version'] or row['expires_at'] and row['expires_at'].timestamp()<=time.time():raise HTTPException(409,'该副本或流式代理已停用，请重新请求播放')
        if not ticket.get('system_probe') and not c.execute('SELECT 1 FROM playback_leases WHERE viewer=%s AND item_id=%s AND connector_id=%s AND expires_at>now()',(body.viewer,ticket['item'],ticket['connector'])).fetchone():raise HTTPException(403,'播放租约已失效')
        if c.execute('SELECT count(*) AS n FROM proxy_transfers WHERE expires_at>now()').fetchone()['n']>=int(cfg['max_transfers']):raise HTTPException(429,'服务器流式代理并发已满',headers={'Retry-After':'10'})
        c.execute("INSERT INTO proxy_transfers(id,connector_id,viewer,expires_at) VALUES(%s,%s,%s,now()+interval '60 seconds')",(lease,ticket['connector'],body.viewer))
    client=None;upstream=None
    def cleanup():
        if upstream is not None:upstream.close()
        if client is not None:client.close()
        with db.tx() as c:c.execute('DELETE FROM proxy_transfers WHERE id=%s',(lease,))
    try:
        # Only the configured OpenList host/path is accepted, never a client URL.
        target=ticket['url'];endpoint(target,bool(ticket.get('allow_private')),{ticket['host']})
        from urllib.parse import urlsplit
        if not urlsplit(target).path.startswith('/p/'):raise HTTPException(403,'代理路径无效')
        headers=ticket['headers']|{'User-Agent':body.ua,'Accept-Encoding':'identity'}
        if body.range:headers['Range']=body.range
        elif body.method=='HEAD':headers['Range']='bytes=0-0'
        if body.if_range:headers['If-Range']=body.if_range
        client=httpx.Client(timeout=httpx.Timeout(20,read=45),follow_redirects=False,trust_env=False)
        upstream=client.send(client.build_request(body.method,target,headers=headers),stream=True)
        if upstream.status_code not in (200,206,416):raise HTTPException(503,'网盘代理暂不可用，请稍后重试')
        if body.range and upstream.status_code==200 and not body.if_range:raise HTTPException(503,'上游未正确响应Range，已停止代理以避免整片误传')
        allowed=('content-type','content-length','content-range','accept-ranges','etag','last-modified')
        response_headers={k:v for k,v in upstream.headers.items() if k.lower() in allowed}
        response_headers.update({'Cache-Control':'private, no-store','X-JW-Delivery':'cloud-proxy','X-Accel-Buffering':'no'})
        status=upstream.status_code
        if body.method=='HEAD' or status==416:
            if 'content-length' in response_headers:response_headers['X-JW-Source-Length']=response_headers.pop('content-length')
            if body.method=='HEAD' and not body.range and status==206:
                total=re.fullmatch(r'bytes 0-0/(\d+)',response_headers.get('content-range',''))
                if not total:raise HTTPException(503,'上游HEAD没有返回有效文件长度')
                response_headers['X-JW-Source-Length']=total[1]
                response_headers.pop('content-range',None);status=200
            cleanup();return Response(status_code=status,headers=response_headers)
        def chunks():
            sent=0;start=last=time.monotonic()
            try:
                for data in upstream.iter_raw(chunk_size=65536):
                    now=time.monotonic()
                    if now-last>=10:
                        with db.tx() as c:
                            active=c.execute("SELECT c.enabled,c.config FROM connectors c JOIN resources r ON r.connector_id=c.id WHERE c.id=%s AND r.id=%s AND r.available AND r.retired_at IS NULL AND r.mapping_version=%s AND (r.expires_at IS NULL OR r.expires_at>now())",(ticket['connector'],ticket['resource'],ticket['mapping_version'])).fetchone()
                            if not active or not active['enabled'] or not active['config'].get('stream_proxy_enabled'):break
                            if not ticket.get('system_probe') and not c.execute('SELECT 1 FROM playback_leases WHERE viewer=%s AND item_id=%s AND connector_id=%s AND expires_at>now()',(body.viewer,ticket['item'],ticket['connector'])).fetchone():break
                            c.execute("UPDATE proxy_transfers SET expires_at=now()+interval '60 seconds',bytes=%s WHERE id=%s",(sent,lease))
                        last=now
                    sent+=len(data)
                    delay=sent/(max(256,int(cfg['limit_kib']))*1024)-(time.monotonic()-start)
                    if delay>0:time.sleep(min(delay,1))
                    yield data
            finally:
                cleanup()
                db.audit('stream_proxy_finished','流式代理连接结束',ticket['resource'],{'account':ticket['connector'],'bytes':sent})
        db.audit('stream_proxy','开始流式代理；消耗服务器流量，不执行转码',ticket['resource'],{'account':ticket['connector'],'method':body.method})
        return StreamingResponse(chunks(),status_code=status,headers=response_headers)
    except Exception as error:
        cleanup()
        if not isinstance(error,HTTPException) or error.status_code==503:
            with db.tx() as c:
                c.execute("UPDATE connectors SET failures=failures+1,circuit_until=now()+interval '120 seconds' WHERE id=%s",(ticket['connector'],))
                c.execute('DELETE FROM link_cache WHERE connector_id=%s',(ticket['connector'],))
                if not ticket.get('system_probe'):c.execute("DELETE FROM playback_leases WHERE viewer=%s AND item_id=%s AND connector_id=%s AND state='reserved'",(body.viewer,ticket['item'],ticket['connector']))
                db.audit('proxy_failure','代理上游暂不可用，保留真实播放租约并尝试健康副本',ticket['resource'],conn=c)
        if isinstance(error,HTTPException):raise
        raise HTTPException(503,'网盘流式代理连接未完成') from None
