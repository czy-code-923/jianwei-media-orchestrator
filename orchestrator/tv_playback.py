"""One logical account: Cookie for storage, a paired TV mount for playback."""
import time,uuid
from pathlib import Path
from fastapi import Depends,HTTPException
from pydantic import BaseModel,Field
from psycopg.types.json import Jsonb
from . import db,cloud
from .security import account_path,cloud_path

def paired(cfg):return bool(cfg.get('tv_playback_root') and cfg.get('tv_playback_id') and cfg.get('tv_playback_driver') in ('QuarkTV','UCTV'))

def only_proxy(cfg):return bool(cfg.get('provider_capabilities',{}).get('only_proxy') and not paired(cfg))

def playback_path(cfg,path):
    original=cloud_path(path,cfg.get('root','/'))
    if not paired(cfg):return original
    suffix=original[len(cfg.get('root','/').rstrip('/')):]
    return cloud_path(cfg['tv_playback_root'].rstrip('/')+'/'+suffix.lstrip('/'),cfg['tv_playback_root'])

class Pair(BaseModel):
    playback_id:uuid.UUID
    path:str=Field(min_length=1,max_length=2048)
    confirm_same_account:bool=False

def bind(cid,body):
    from .adapters import OpenList
    from .cloud_checks import http_probe
    rows={r['id']:r for r in db.connectors('openlist',enabled=False)}
    source=rows.get(cid);target=rows.get(body.playback_id)
    if not source or not target or not body.confirm_same_account:raise HTTPException(400,'请确认两个挂载属于同一网盘账号，并选择对应TV读取通道')
    cfg=source['config'];tc=target['config'];expected={'Quark':'QuarkTV','UC':'UCTV'}.get(cfg.get('driver'))
    if not expected or tc.get('driver')!=expected or not cfg.get('managed_cloud') or not tc.get('managed_cloud') or cfg.get('url')!=tc.get('url'):raise HTTPException(400,'仅可绑定同一托管OpenList中对应品牌的Cookie和TV挂载')
    if tc.get('playback_helper_for') not in (None,'',str(cid)):raise HTTPException(409,'TV挂载已经绑定其他账号')
    if tc.get('deleted') or tc.get('deleting') or cfg.get('deleted') or cfg.get('deleting'):raise HTTPException(409,'挂载正在移除')
    with cloud.Control() as ctl:
        native=next((x for x in ctl.storages() if x['mount_path']==tc['root']),None)
    if not native or native.get('status')!='work':raise HTTPException(409,'TV授权尚未完成，请先扫码确认并完成目录验证')
    path=account_path(body.path,cfg['root']);original=OpenList(source).stat(path)
    from .media import VIDEO
    if original.get('is_dir') or int(original.get('size',0))<=0 or Path(path).suffix.lower() not in VIDEO:raise HTTPException(400,'需要当前账号中真实且大小已知的视频文件')
    updated=cfg|{'tv_playback_id':str(target['id']),'tv_playback_root':tc['root'],'tv_playback_driver':expected}
    candidate=OpenList(source|{'config':updated})
    # Uses the Cookie account's API lease and playback slots, never a second pool.
    check=http_probe(candidate.link(path,'Mozilla/5.0'),{'User-Agent':'Mozilla/5.0'})
    head_compat=not check.get('head') and bool(db.setting('gateway_head_metadata_supported',False))
    if not all(check.get(k) for k in ('direct_link','range')) or not (check.get('head') or head_compat) or check.get('size')!=int(original['size']):raise HTTPException(409,'TV原文件直链、Range、文件大小或网关HEAD兼容尚未通过；未改变原账号策略')
    with db.tx() as c:
        locked=c.execute('SELECT id,config FROM connectors WHERE id=ANY(%s) ORDER BY id FOR UPDATE',([cid,target['id']],)).fetchall()
        if len(locked)!=2 or any(r['config'].get('deleting') or r['config'].get('deleted') for r in locked):raise HTTPException(409,'账号正在移除')
        if c.execute('SELECT 1 FROM playback_leases WHERE connector_id=ANY(%s) AND expires_at>now()',([cid,target['id']],)).fetchone():raise HTTPException(409,'账号有活动播放，请等待播放结束后绑定')
        if next(r for r in locked if r['id']==target['id'])['config'].get('playback_helper_for') not in (None,'',str(cid)):raise HTTPException(409,'TV挂载已被其他账号绑定')
        patch={k:v for k,v in updated.items() if k.startswith('tv_playback_')}
        patch|={'redirect_compatible':True,'delivery_mode':'direct','stream_proxy_enabled':False,'head_compat':head_compat}
        proof=check|{'kind':'playback','state':'passed','tested_at':int(time.time()),'resolved_path':path,'tv_playback':True,'requires_proxy':False,'head_compat':head_compat}
        c.execute("UPDATE connectors SET config=config||%s,health=(health-'direct_backoff_until')||jsonb_build_object('playback_probe',%s::jsonb,'playback_probes',coalesce(health->'playback_probes','{}'::jsonb)||jsonb_build_object('playback',%s::jsonb)) WHERE id=%s",(Jsonb(patch),Jsonb(proof),Jsonb(proof),cid))
        c.execute("UPDATE connectors SET enabled=false,config=config||%s WHERE id=%s",(Jsonb({'playback_helper_for':str(cid),'delivery_mode':'off','redirect_compatible':False,'stream_proxy_enabled':False}),target['id']))
        c.execute('DELETE FROM link_cache WHERE connector_id=ANY(%s)',([cid,target['id']],))
        db.audit('tv_playback_pair','Cookie继续负责读写，TV通道负责原文件302；共用原账号播放槽位和接口预算，未生成第二份STRM',cid,{'playback_account':str(target['id']),'size':check['size']},conn=c)
    return {'ok':True,'direct_link':True,'range':True,'head':bool(check.get('head')),'head_compat':head_compat,'size':check['size'],'message':'TV原文件302验证通过；Cookie写入保留，播放代理已关闭，共用原账号槽位和限速。'+('HEAD由网关文件信息兼容，不转发视频字节。' if head_compat else '')}

def install(app,admin):
    @app.post('/api/cloud/accounts/{cid}/playback',dependencies=[Depends(admin)])
    def save(cid:uuid.UUID,body:Pair):return bind(cid,body)
    @app.delete('/api/cloud/accounts/{cid}/playback',dependencies=[Depends(admin)])
    def unbind(cid:uuid.UUID):
        with db.tx() as c:
            row=c.execute('SELECT config FROM connectors WHERE id=%s FOR UPDATE',(cid,)).fetchone()
            if not row:raise HTTPException(404,'账号不存在')
            if c.execute('SELECT 1 FROM playback_leases WHERE connector_id=%s AND expires_at>now()',(cid,)).fetchone():raise HTTPException(409,'账号有活动播放，请等待播放结束后解绑')
            target=row['config'].get('tv_playback_id')
            c.execute("UPDATE connectors SET config=(config-'tv_playback_id'-'tv_playback_root'-'tv_playback_driver')||'{\"redirect_compatible\":false,\"delivery_mode\":\"off\",\"stream_proxy_enabled\":false}'::jsonb WHERE id=%s",(cid,))
            if target:c.execute("UPDATE connectors SET config=config-'playback_helper_for' WHERE id=%s",(target,))
            c.execute('DELETE FROM link_cache WHERE connector_id=%s',(cid,))
            db.audit('tv_playback_unpair','已解除TV读取通道；Cookie写入保留，播放参与保持关闭，需重新验证后开启',cid,conn=c)
        return {'ok':True}
