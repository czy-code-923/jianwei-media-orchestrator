"""Explicit share intake reuses the durable feed queue, never the playback path."""
import re
import json
import uuid
from pathlib import PurePosixPath
from urllib.parse import urlsplit,parse_qs,urlencode,urlunsplit
from fastapi import Depends,HTTPException
from pydantic import BaseModel,Field
from psycopg.types.json import Jsonb
from . import db,media,naming,catalog,metadata_policy
from .security import cloud_path,seal,digest,GuardError
from .adapters import UpstreamError


DRIVERS={'115 Cloud':'115','Quark':'quark','UC':'uc','AliyundriveOpen':'aliyun','Aliyundrive':'aliyun','GoogleDrive':'google','Onedrive':'onedrive','BaiduNetdisk':'baidu','PikPak':'pikpak'}

def normalize_link(text):
    # Messaging clients sometimes nest Markdown links or escape the brackets.
    found=re.search(r'https://[^\s<>"\[\]\\()]+',text.strip())
    if not found:raise HTTPException(400,'请粘贴 HTTPS 网盘分享链接')
    parsed=urlsplit(found[0].rstrip('，。；;'))
    from .feeds import identify
    try:info=identify(parsed.geturl())
    except ValueError as e:raise HTTPException(400,str(e)) from e
    if info['kind']!='share':raise HTTPException(400,'此入口只接收网盘分享；RSS 请在 RSS 订阅添加')
    try:port=parsed.port
    except ValueError as e:raise HTTPException(400,'分享链接端口无效') from e
    if port not in (None,443):raise HTTPException(400,'分享链接不支持自定义端口')
    query=parse_qs(parsed.query)
    password=re.search(r'(?:提取码|访问码|密码)\s*[:：]?\s*([A-Za-z0-9]{4,12})',text)
    if password and not any(k in query for k in ('password','receive_code','pwd')):query['password']=[password[1]]
    return urlunsplit(('https',parsed.netloc.lower(),parsed.path,urlencode(query,doseq=True),'')),info


def account_options():
    rows=[]
    for row in db.connectors('openlist'):
        cfg=row['config'];driver=cfg.get('driver','')
        if cfg.get('read_only') or cfg.get('playback_helper_for') or cfg.get('deleting') or cfg.get('provider_capabilities',{}).get('no_upload') or driver in ('QuarkTV','UCTV'):continue
        provider=next((v for k,v in DRIVERS.items() if k.casefold()==driver.casefold()),'mounted')
        rows.append({'id':str(row['id']),'name':row['name'],'root':cfg.get('root','/'),'provider':provider,
                     'native_share':provider=='115' and driver=='115 Cloud',
                     'note':'原生云端转存，不下载视频到VPS' if driver=='115 Cloud' else '需已授权分享来源挂载；驱动复制可能使用服务器流量'})
    return rows


class Intake(BaseModel):
    url:str=Field(min_length=1,max_length=8192)
    account_id:uuid.UUID
    path:str=Field(default='',max_length=2048)
    title_hint:str=Field(default='',max_length=120)
    season_hint:int|None=Field(default=None,ge=0,le=1000)
    identity:dict=Field(default_factory=dict)
    watch:bool=False
    interval_seconds:int=Field(default=3600,ge=600,le=604800)
    source_account:uuid.UUID|None=None
    source_path:str=Field(default='',max_length=2048)
    allow_server_copy:bool=False


def submit(body):
    url,info=normalize_link(body.url)
    choice=next((a for a in account_options() if a['id']==str(body.account_id)),None)
    if not choice:raise HTTPException(409,'目标账号未启用或仅支持读取，请在网盘账号中处理')
    if choice['provider'] not in (info['provider'],'mounted'):raise HTTPException(400,'分享类型与目标网盘不一致；跨网盘复制请使用副本任务')
    if not choice['native_share'] and not (body.source_account and body.source_path and body.allow_server_copy):
        raise HTTPException(409,'此驱动尚无已验证的分享直存接口；请在高级选项绑定已授权来源挂载并确认服务器复制')
    try:path=cloud_path(body.path or choice['root'].rstrip('/')+'/Inbox',choice['root'])
    except GuardError as e:raise HTTPException(400,str(e)) from e
    if body.identity and not media.valid_identity(body.identity):raise HTTPException(400,'指定资料编号无效')
    policy=db.setting('policy',{})
    cfg={'share_intake':True,'auto_recognize':True,'auto_transfer':True,'auto_import':True,
         'target_account':str(body.account_id),'primary_account':str(body.account_id),
         'destination_path':path,'title_hint':body.title_hint.strip(),'season_hint':body.season_hint,
         'identity':media.normalize_identity(body.identity) if body.identity else {},
         'collection_only':bool(body.identity.get('episode_start') or body.identity.get('episode_end')),
         'interval_seconds':body.interval_seconds,'max_size_gb':policy.get('max_size_gb',1000),
         'daily_budget_gb':10000,'quality':policy.get('quality','2160p'),
         'source_account':str(body.source_account) if body.source_account else '',
         'source_path':body.source_path,'allow_server_copy':body.allow_server_copy}
    # Job identities normalize a single episode by dropping range fields.
    # A share scanner instead needs an explicit range to reject other files.
    if cfg['identity'].get('media_type')=='tv' and cfg['identity'].get('episode'):
        episode=int(cfg['identity'].pop('episode'))
        cfg['identity'].update(episode_start=episode,episode_end=episode)
        cfg['collection_only']=True
    scope=''
    if cfg['collection_only']:
        scope='\0'+json.dumps(cfg['identity'],sort_keys=True,separators=(',',':'))
    key=digest(url+'\0'+str(body.account_id)+'\0'+path+scope)
    cfg['intake_key']=key
    fid=uuid.uuid5(uuid.NAMESPACE_URL,'jianwei-share:'+key)
    with db.tx() as c:
        c.execute('SELECT pg_advisory_xact_lock(hashtextextended(%s,72))',(key,))
        old=c.execute("SELECT * FROM feeds WHERE id=%s OR config->>'intake_key'=%s ORDER BY (config->>'deleted' IS DISTINCT FROM 'true') DESC,created_at DESC LIMIT 1 FOR UPDATE",(fid,key)).fetchone()
        if old and old['config'].get('deleted') is not True:
            return {'ok':True,'id':str(old['id']),'skipped':True,'message':'此链接已提交到同一账号和目录；未重复转存，可在记录中查看或修正资料'}
        if old:fid=uuid.uuid4()
        c.execute("INSERT INTO feeds(id,name,kind,provider,secret,config,enabled,manual_requested) VALUES(%s,%s,'share',%s,%s,%s,%s,true)",
                  (fid,body.title_hint.strip() or '分享即时入库',info['provider'],seal({'url':url}),Jsonb(cfg),body.watch))
        db.audit('share_intake','已提交分享读取、自动识别、转存与入库；遵守账号限速和播放优先',fid,{'provider':info['provider'],'watch':body.watch},conn=c)
    return {'ok':True,'id':str(fid),'message':'已排队自动识别、转存并入库；身份不明确或限流时会保留进度并提示'}


def resolve_entry(entry):
    """Exact metadata identities only; numeric episode filenames need context."""
    cfg=entry['config']
    from .security import unseal
    secret=unseal(entry['secret']);name=secret.get('source_name') or entry['title']
    hint=cfg.get('title_hint','').strip()
    path='/'+hint+'/'+name if hint else '/'+name
    parsed=naming.parse(path)
    if parsed.get('manual_reason'):
        return None,parsed['manual_reason']+'；可在分享记录补充作品名或指定资料'
    if not hint and str(parsed.get('title','')).isdigit():return None,'分享只有数字编号，没有作品名；请补充作品名后自动匹配'
    if hint:parsed['title']=hint
    if parsed.get('episode') is None:
        number=re.fullmatch(r'(?i)(\d{1,4})(?:[ ._-]*(?:4K|8K|\d{3,4}p|HEVC|H26[45]))*',PurePosixPath(name).stem)
        if number and hint:parsed.update(episode=int(number[1]),media_type='tv')
    if cfg.get('season_hint') is not None:parsed.update(season=cfg['season_hint'],media_type='tv')
    ident=dict(cfg.get('identity') or entry.get('identity') or {})
    if not ident.get('media_id'):
        ident,reason=metadata_policy.match(parsed)
        if not ident:return None,reason
    ident=ident|{'media_type':parsed['media_type']}
    if parsed.get('season') is not None:ident['season']=parsed['season']
    meta=media.metadata(ident,parsed['title'])
    entry['display_title']=meta['_title']
    aliases={catalog.normalized(x) for x in [meta.get('_title',''),meta.get('name',''),meta.get('title',''),meta.get('original_name',''),meta.get('original_title',''),*meta.get('_aliases',[])] if x}
    if not hint and parsed.get('file_title') and not parsed['file_title'].isdigit() and parsed['file_title']!=parsed['title'] and not __import__('orchestrator.title_identity',fromlist=['compatible']).compatible(parsed['file_title'],meta,ident):return None,'文件名与目录的剧名不一致，请补充作品名核对'
    if parsed['media_type']=='tv':
        episode=parsed.get('episode')
        if not episode:return None,'已匹配剧名，但文件没有明确单集编号，请补充资料；不会按第一集猜测'
        if not ident.get('season'):
            seasons=[s for s in meta.get('_seasons',[]) if int(s.get('season_number',0))>0 and any(int(e.get('episode_number',0))==episode for e in s.get('episodes',[]))]
            if len(seasons)!=1:return None,'同集号对应多个季或资料没有该集，请补充季数'
            ident['season']=int(seasons[0]['season_number'])
        season=meta.get('_season') or next((s for s in meta.get('_seasons',[]) if int(s.get('season_number',0))==ident['season']),{})
        if not any(int(e.get('episode_number',0))==episode for e in season.get('episodes',[])):return None,'资料源没有该季集，请核对作品或季数'
        ident['episode']=episode
    return media.normalize_identity(ident),'已按资料源优先级唯一确认身份'


def install(app,admin):
    @app.get('/api/shares/accounts',dependencies=[Depends(admin)])
    def accounts():return {'items':account_options()}

    @app.post('/api/shares',dependencies=[Depends(admin)])
    def create(body:Intake):return submit(body)

    class Hint(BaseModel):
        title_hint:str=Field(min_length=2,max_length=120)
        season_hint:int|None=Field(default=None,ge=0,le=1000)

    @app.post('/api/shares/{fid}/resolve',dependencies=[Depends(admin)])
    def resolve(fid:uuid.UUID,body:Hint):
        with db.tx() as c:
            feed=c.execute("SELECT * FROM feeds WHERE id=%s AND kind='share' AND config->>'deleted' IS DISTINCT FROM 'true' FOR UPDATE",(fid,)).fetchone()
            if not feed:raise HTTPException(404,'分享记录不存在')
            if c.execute('SELECT 1 FROM feed_entries WHERE feed_id=%s AND lease_until>now() LIMIT 1',(fid,)).fetchone():raise HTTPException(409,'此分享正在处理，请稍后补充资料')
            cfg=feed['config']|{'title_hint':body.title_hint.strip(),'season_hint':body.season_hint,'auto_recognize':True}
            c.execute('UPDATE feeds SET config=%s WHERE id=%s',(Jsonb(cfg),fid))
            c.execute("UPDATE feed_entries SET state='pending',manual_run=true,next_run=now(),attempts=0,error='' WHERE feed_id=%s AND state='review' AND job_id IS NULL",(fid,))
            db.audit('share_identity_hint','已补充分享作品名，重新排队自动匹配；未修改已入库资源',fid,conn=c)
        return {'ok':True,'message':'已补充作品名并重新排队；已有任务和已入库资源保持'}


def recover_manual_handoffs():
    """Restore only the persisted user intent lost by older recognition workers."""
    with db.tx() as c:
        rows=c.execute("""UPDATE jobs j SET context=(j.context-'automatic_origin')||'{"manual_run":true}'::jsonb,
          next_run=least(j.next_run,now()) FROM feed_entries e JOIN feeds f ON f.id=e.feed_id
          WHERE e.job_id=j.id AND e.manual_run AND e.state='importing' AND f.config->>'share_intake'='true'
          AND j.state IN ('searching','downloading','uploading','verifying','importing') AND NOT j.cancel_requested
          AND j.context->>'manual_run' IS DISTINCT FROM 'true' RETURNING j.id""").fetchall()
        if rows:db.audit('share_handoff_recovery','恢复手动分享的入库执行意图，未修改进度、文件或工作器租约','',{'count':len(rows)},conn=c)
    return len(rows)
