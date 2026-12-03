"""Administrator diagnostics reveal capabilities, never signed URLs or tokens."""
import uuid
from typing import Literal
import httpx
from fastapi import Depends,HTTPException
from pydantic import BaseModel,Field
from psycopg.types.json import Jsonb
from . import db
from .adapters import OpenList
from .security import cloud_path,redacted_error

class Probe(BaseModel):
    path:str=Field(default='',max_length=2048)
    kind:Literal['directory','playback','proxy']='playback'
    enable_redirect:bool=False

def install(app,admin):
    @app.post('/api/cloud/accounts/{cid}/probe',dependencies=[Depends(admin)])
    def probe(cid:uuid.UUID,body:Probe):
        with db.tx() as c:row=c.execute("SELECT * FROM connectors WHERE id=%s AND kind='openlist'",(cid,)).fetchone()
        if not row:raise HTTPException(404,'网盘账号不存在')
        cloud=OpenList(row);result={'directory':None,'direct_link':False,'range':False,'head':False,'proxy_only':bool(row['config'].get('provider_capabilities',{}).get('only_proxy'))}
        try:
            path=body.path
            if not path:
                with db.tx() as c:r=c.execute('SELECT path FROM resources WHERE connector_id=%s AND available AND retired_at IS NULL ORDER BY verified_at DESC NULLS LAST LIMIT 1',(cid,)).fetchone()
                path=r['path'] if r else ''
            if body.kind=='directory':
                cloud.list(row['config'].get('root','/'));result['directory']=True;result['message']='目录授权与读取已验证；可单独运行播放链路测试。'
            elif body.kind=='proxy' and path:
                cloud_path(path,row['config'].get('root','/'));ref=cloud.proxy_link(path,'JianweiMedia/diagnostics')
                with httpx.Client(timeout=15,follow_redirects=False,trust_env=False) as client:
                    with client.stream('GET',ref['url'],headers=ref['headers']|{'User-Agent':'JianweiMedia/diagnostics','Range':'bytes=0-0','Accept-Encoding':'identity'}) as response:
                        byte=next(response.iter_bytes(chunk_size=1),b'');result['http_status']=response.status_code
                        result['range']=response.status_code==206 and response.headers.get('content-range','').lower().startswith('bytes 0-0/') and bool(byte)
                    result['head']=client.head(ref['url'],headers=ref['headers']).status_code in (200,206)
                result['proxy_verified']=result['range'] and result['head'];result['message']='流式代理Range和HEAD通过；账号开关仍需单独开启，代理消耗VPS流量且不执行转码。' if result['proxy_verified'] else '代理能力未全部通过，请检查授权、会员和驱动。'
            elif result['proxy_only']:result['message']='驱动仅支持代理。可在账号卡片单独开启流式代理；默认关闭，消耗VPS流量，不自动开启转码。'
            elif not path:result['message']='请选择账号内一个媒体文件做直链与Range测试；目录授权可单独测试，不递归扫盘找样本。'
            else:
                cloud_path(path,row['config'].get('root','/'));url=cloud.link(path,'JianweiMedia/diagnostics')
                with httpx.Client(timeout=15,follow_redirects=False,trust_env=False) as client:
                    with client.stream('GET',url,headers={'User-Agent':'JianweiMedia/diagnostics','Range':'bytes=0-0'}) as response:
                        byte=next(response.iter_bytes(chunk_size=1),b'');result['http_status']=response.status_code
                        result['range']=response.status_code==206 and response.headers.get('content-range','').lower().startswith('bytes 0-0/')
                        result['direct_link']=response.status_code in (200,206) and bool(byte) and not any(x in response.headers.get('content-type','').lower() for x in ('text/html','application/json'))
                    result['head']=client.head(url,headers={'User-Agent':'JianweiMedia/diagnostics'}).status_code in (200,206)
                result['message']='直链、Range与HEAD均通过，可使用302；实际客户端仍受UA、IP和链接有效期约束。' if all(result[x] for x in ('direct_link','range','head')) else '部分播放能力未通过，未自动启用302；请检查会员、驱动、授权及客户端要求。'
                if body.enable_redirect and all(result[x] for x in ('direct_link','range','head')):
                    with db.tx() as c:c.execute("UPDATE connectors SET config=config||'{\"redirect_compatible\":true}'::jsonb WHERE id=%s",(cid,))
        except Exception as error:result['message']='诊断未完成：'+redacted_error(error)
        with db.tx() as c:
            c.execute("UPDATE connectors SET health=health||jsonb_build_object('playback_probe',%s::jsonb,'probe_at',now()::text) WHERE id=%s",(Jsonb(result),cid))
            db.audit('cloud_playback_probe',result['message'],cid,{'directory':result['directory'],'direct_link':result['direct_link'],'range':result['range'],'head':result['head']},conn=c)
        return result
