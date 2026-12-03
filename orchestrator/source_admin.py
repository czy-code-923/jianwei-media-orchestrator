"""Explicit source controls; never disclose tracker passkeys in status responses."""
import uuid
from fastapi import Depends,HTTPException
from pydantic import BaseModel,Field
from psycopg.types.json import Jsonb
from . import db,sources

class SourceSettings(BaseModel):
    download_cost_mode:str=Field(default='allow',pattern='^(free_only|budget|allow)$')
    seedbox_accounting:bool=False
    metered_daily_gb:float=Field(default=0,ge=0,le=100000)
    free_buffer_seconds:int=Field(default=1800,ge=300,le=86400)
    ratio_auto:bool=False
    download_enabled:bool=True
    download_priority:int=Field(default=50,ge=0,le=100)
    download_paused_until:int=Field(default=0,ge=0)
    download_reason:str=Field(default='',max_length=160)
    ratio_current:float|None=Field(default=None,ge=0)
    ratio_floor:float=Field(default=0,ge=0)
    download_site_id:uuid.UUID|None=None

def install(app,admin):
    @app.post('/api/sources/{sid}/accounting',dependencies=[Depends(admin)])
    def accounting(sid:uuid.UUID):
        from . import pt_accounting
        row=sources.catalog().get(str(sid))
        if not row or row['kind']!='mteam':raise HTTPException(409,'此站点没有已实现的账户统计API，请手工登记分享率')
        return {'accounting':pt_accounting.refresh(row),'budget':pt_accounting.usage(sid),'note':'下载器显示实际传输字节；站点统计为计费下载量，可能有Tracker延迟。盒子IP不享受馒头促销。'}
    @app.get('/api/sources',dependencies=[Depends(admin)])
    def list_sources():
        rows=sources.catalog()
        defaults=db.setting('policy',{})
        from . import pt_accounting
        return {'default_policy':{k:defaults[k] for k in ('quality','source_mode','site_ids','primary_account','account_ids','secondary_accounts') if k in defaults},'items':[{'id':x['id'],'name':x['name'],'kind':x['kind'],'enabled':x['enabled'],'settings':{k:x['config'].get(k,f.default) for k,f in SourceSettings.model_fields.items()},'accounting':db.setting('pt_accounting:'+str(x['id']),{}),'budget':pt_accounting.usage(x['id']),'blocked_reason':sources.reason(x) or (sources.reason(rows[x['config']['download_site_id']]) if x['config'].get('download_site_id') in rows else '')} for x in rows.values()]}
    @app.put('/api/sources/{sid}',dependencies=[Depends(admin)])
    def save_source(sid:uuid.UUID,body:SourceSettings):
        rows=sources.catalog();row=rows.get(str(sid))
        if not row:raise HTTPException(404,'资源站点或 RSS 不存在')
        if body.download_site_id and (str(body.download_site_id) not in rows or rows[str(body.download_site_id)]['kind']=='rss' or str(body.download_site_id)==str(sid)):raise HTTPException(400,'RSS 应绑定一个独立 PT 站点，不能绑定 RSS 或自身')
        value=body.model_dump(mode='json')
        with db.tx() as c:c.execute('UPDATE connectors SET config=config||%s WHERE id=%s',(Jsonb(value),sid))
        db.audit('source_policy','下载来源可用性、优先级及分享率保护已更新；检索权限独立保留',sid)
        return {'ok':True}
    @app.get('/api/integrations/guide',dependencies=[Depends(admin)])
    def guide():
        return {'items':[
          {'name':'求片工作器密钥','generation':'用户管理系统 → TMDB与资料源 → 工作器密钥（仅 media:sync，90 天）','input':'媒体管家 → 后台连接 → 用户管理系统 → API Key / Token','endpoint':'/api/v2/integrations/media-requests','renew':'求片同步 → 续期 90 天；使用该密钥所属管理员当前网页密码，不保存密码'},
          {'name':'Emby API Key','generation':'Emby 私有原生控制台 → 高级 → API 密钥','input':'媒体管家 → 后台连接 → Emby → API Key / Token','endpoint':'/Items、/Library/VirtualFolders'},
          {'name':'PT 访问令牌 / RSS','generation':'站点本人 API / RSS 设置；通用站点通过自有 Torznab 索引器','input':'PT 站点 → 添加连接；RSS 与网盘订阅 → 添加订阅','endpoint':'M-Team API / Torznab API / RSS HTTPS'},
          {'name':'资料源 API','generation':'各资料源开发者设置，公开资料源无需密钥','input':'刮削资料源 → 添加 / 配置 → API Key / Token','endpoint':'TMDB / TVDB / 公开资料源'},
          {'name':'网盘授权','generation':'网盘账号 → 接入网盘；按实际驱动使用扫码 / OAuth / 自有凭据','input':'网盘账号 → 对应账号 → 授权设置','endpoint':'OpenList 托管驱动'},
          {'name':'机器人 / 仓库 / DNS API','generation':'对应供应商的自有凭据管理','input':'频道播报 → 绑定；系统设置 → 仓库只读凭据 / 域名证书','endpoint':'Telegram Bot API / GitHub / Cloudflare DNS-01'}],
          'secrets':'存量密钥不回显明文；密码框可显示当前输入并复制。只显示一次的新建密钥应立即安全保存。',
          'password':'两套后台密码独立。更改原用户后台密码不会更改媒体管家密码，也不需要重建工作器 API Key；二次验证使用当时的当前密码。'}
