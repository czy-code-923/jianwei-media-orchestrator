"""Bounded file diagnostics; declared capability is not verified playback."""
import time,uuid
from typing import Literal
from urllib.parse import urlsplit,urljoin
import httpx
from fastapi import Depends,HTTPException
from pydantic import BaseModel,Field
from psycopg.types.json import Jsonb
from . import db
from .adapters import OpenList,Deferred
from .security import account_path,redacted_error,endpoint,GuardError

class Probe(BaseModel):
    path:str=Field(default='',max_length=2048)
    kind:Literal['directory','playback','proxy']='playback'
    enable_redirect:bool=False

def http_probe(url,headers,proxy=False):
    result={'http_status':None,'range':False,'head':False,'direct_link':False,'content_type':''}
    with httpx.Client(timeout=15,follow_redirects=False,trust_env=False) as client:
        for _ in range(4):
            with client.stream('GET',url,headers=headers|{'Range':'bytes=0-0','Accept-Encoding':'identity'}) as response:
                if response.status_code in (301,302,303,307,308):
                    target=urljoin(url,response.headers.get('location',''))
                    if proxy and urlsplit(target).netloc!=urlsplit(url).netloc:raise GuardError('代理重定向超出原挂载服务，已停止转发授权')
                    endpoint(target,proxy,{urlsplit(url).hostname} if proxy else None)
                    url=target;continue
                byte=next(response.iter_bytes(chunk_size=1),b'');kind=response.headers.get('content-type','').lower()
                result.update(http_status=response.status_code,content_type=kind.split(';')[0],range=response.status_code==206 and response.headers.get('content-range','').lower().startswith('bytes 0-0/'),direct_link=response.status_code in (200,206) and bool(byte) and not any(t in kind for t in ('text/html','application/json')))
                total=response.headers.get('content-range','').rsplit('/',1)[-1]
                if total.isdigit():result['size']=int(total)
                break
        # Some original-file endpoints stall on an unbounded HEAD. The relay
        # uses a one-byte HEAD upstream and restores the full object length.
        result['head']=client.head(url,headers=headers|({'Range':'bytes=0-0'} if proxy else {})).status_code in (200,206)
    return result

def install(app,admin):
    @app.post('/api/cloud/accounts/{cid}/probe',dependencies=[Depends(admin)])
    def probe(cid:uuid.UUID,body:Probe):
        with db.tx() as c:row=c.execute("SELECT * FROM connectors WHERE id=%s AND kind='openlist'",(cid,)).fetchone()
        if not row:raise HTTPException(404,'网盘账号不存在')
        from .tv_playback import only_proxy
        result={'directory':None,'direct_link':False,'range':False,'head':False,'proxy_only':only_proxy(row['config']),'kind':body.kind,'tested_at':int(time.time()),'state':'untested'}
        try:
            cloud=OpenList(row);path=body.path
            if not path:
                with db.tx() as c:r=c.execute('SELECT path FROM resources WHERE connector_id=%s AND available AND retired_at IS NULL ORDER BY verified_at DESC NULLS LAST LIMIT 1',(cid,)).fetchone()
                path=r['path'] if r else ''
            if path:path=account_path(path,row['config'].get('root','/'));result['resolved_path']=path
            if body.kind=='directory':
                cloud.list(row['config'].get('root','/'));result.update(directory=True,state='passed',message='目录授权与读取通过；播放能力需单独测试。')
            elif not path:result['message']='请填写盘内媒体路径，例如 /Quarktemp/05.mkv；系统自动拼接当前账号挂载目录。不递归扫盘寻找样本。'
            elif body.kind=='proxy':
                ref=cloud.proxy_link(path,'Mozilla/5.0');check=http_probe(ref['url'],ref['headers']|{'User-Agent':'Mozilla/5.0'},proxy=True)
                result.update(check,direct_link=False,proxy_verified=check['range'] and check['head'],state='passed' if check['range'] and check['head'] else 'limited')
                result['message']='代理Range和HEAD通过。是否参与播放仍由账号策略决定；VPS流量会被消耗，不执行转码。' if result['proxy_verified'] else '代理未全部通过：请核对挂载Web代理许可、授权、会员和样本；未自动改变播放策略。'
            elif result['proxy_only']:
                result.update(requires_proxy=True,state='proxy_required',message='当前安装驱动的私有文件接口需要授权头，不能裸302。可选择并验证VPS代理；同品牌其他驱动或公开分享链接应分别判断。')
            else:
                url=cloud.link(path,'Mozilla/5.0');check=http_probe(url,{'User-Agent':'Mozilla/5.0'})
                head_compat=not check.get('head') and bool(check.get('direct_link') and check.get('range') and check.get('size') and db.setting('gateway_head_metadata_supported',False))
                result.update(check,head_compat=head_compat,state='passed' if check['direct_link'] and check['range'] and (check['head'] or head_compat) else 'limited')
                if 'mpegurl' in check['content_type']:result.update(state='limited',direct_link=False)
                if result['state']=='passed':result['message']='原文件302和Range通过；'+('HEAD由网关文件信息兼容，VPS不转发视频。' if head_compat else 'CDN HEAD通过。')+'客户端仍需满足UA、IP和链接时效约束。'
                elif 'mpegurl' in check['content_type']:result['message']='这是网盘端HLS播放清单，不是原文件字节地址；当前不自动作为通用文件302来源，请核对客户端或使用原文件代理。'
                else:result['message']='已取得外部链接，但Range或HEAD未通过；可能受UA、IP、会员或接口方式限制，未自动启用通用302。'
                if body.enable_redirect and result['state']=='passed':
                    policy='auto' if row['config'].get('stream_proxy_enabled') else 'direct'
                    with db.tx() as c:c.execute('UPDATE connectors SET config=config||%s WHERE id=%s',(Jsonb({'redirect_compatible':True,'delivery_mode':policy,'head_compat':head_compat}),cid))
        except Exception as error:
            reason=error.safe_message if hasattr(error,'safe_message') else str(error) if isinstance(error,GuardError) else redacted_error(error)
            result.update(state='deferred' if isinstance(error,Deferred) else 'proxy_required' if getattr(error,'requires_proxy',False) else 'failed',requires_proxy=bool(getattr(error,'requires_proxy',False)),message=reason)
            if isinstance(error,Deferred):result['retry_after']=error.retry_after
        with db.tx() as c:
            c.execute("UPDATE connectors SET health=health||jsonb_build_object('playback_probe',%s::jsonb,'probe_at',now()::text,'playback_probes',coalesce(health->'playback_probes','{}'::jsonb)||jsonb_build_object(%s::text,%s::jsonb)) WHERE id=%s",(Jsonb(result),body.kind,Jsonb(result),cid))
            db.audit('cloud_playback_probe',result['message'],cid,{'kind':body.kind,'state':result['state']},conn=c)
        return result
