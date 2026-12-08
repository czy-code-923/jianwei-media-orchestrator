"""入库频道播报发件箱；个人求片通知仍由用户管理系统定向发送。"""
import html
import json
import re
import uuid
from pathlib import Path
import httpx
from fastapi import Depends,HTTPException
from pydantic import BaseModel,Field
from psycopg.types.json import Jsonb
from . import db,config,media
from .security import seal,unseal,digest,redacted_error
from .adapters import UpstreamError

def content_proofs(c,files):
    """Stable across a move, a parent/child job, and equivalent cloud copies."""
    result=[]
    for f in files:
        try:rid=uuid.UUID(str(f.get('id','')))
        except (ValueError,TypeError,AttributeError):rid=None
        r=c.execute('SELECT id,provider_hash,size FROM resources WHERE id=%s',(rid,)).fetchone() if rid else None
        result.append(('hash:'+r['provider_hash'].lower() if r and r['provider_hash'] else 'resource:'+str(r['id']) if r else 'path:'+str(f.get('path','')),int(r['size'] if r else f.get('size',0))))
    return sorted(result)

def enqueue(c,job,force=False):
    settings=db.setting('notifications',{})
    if not force and (not settings.get('enabled') or not job['context'].get('organized')):return
    proofs=content_proofs(c,job['context'].get('files',[]))
    identity_key=media.asset_key(job['identity'])
    key='v2:'+digest(identity_key+'\0'+json.dumps(proofs))
    if not force:
        c.execute('SELECT pg_advisory_xact_lock(hashtextextended(%s,212))',(key,))
        # Rolling-upgrade compatibility: a parent may complete after its child
        # already sent the old path-based event. Reuse that delivered evidence.
        old=c.execute("""SELECT j.context FROM notification_outbox n JOIN jobs j ON j.id=n.job_id
          WHERE split_part(j.asset_key,'@resource:',1)=%s AND n.state IN ('pending','sent') AND n.event_key NOT LIKE 'v2:%%'
          AND (j.created_at>=(SELECT created_at FROM jobs WHERE id=%s) OR n.sent_at>=(SELECT created_at FROM jobs WHERE id=%s))
          ORDER BY n.sent_at DESC NULLS LAST,n.id LIMIT 100""",(identity_key,job['id'],job['id'])).fetchall()
        if any(content_proofs(c,r['context'].get('files',[]))==proofs for r in old):return
    if force:key+=':'+uuid.uuid4().hex
    identity=job['identity'];size=sum(f.get('size',0) for f in job['context'].get('files',[]))
    if not size:
        resources=c.execute("SELECT DISTINCT ON(emby_source_id) identity,size FROM resources WHERE available AND verified_at IS NOT NULL AND emby_item_id=%s ORDER BY emby_source_id,verified_at DESC",(job['context'].get('emby_id',''),)).fetchall()
        if resources:identity=resources[0]['identity'];size=sum(r['size'] for r in resources)
    c.execute('INSERT INTO notification_outbox(id,event_key,job_id,payload) VALUES(%s,%s,%s,%s) ON CONFLICT(event_key) DO NOTHING',
              (uuid.uuid4(),key,job['id'],Jsonb({'title':job['title'],'identity':identity,'emby_id':job['context'].get('emby_id',''),'size':size,'content_proofs':proofs})))

def caption(payload,metadata):
    identity=payload['identity'];title=metadata.get('_title') or payload['title']
    year=(metadata.get('release_date') or metadata.get('first_air_date') or '')[:4]
    episode=f" · 第 {identity.get('season',1)} 季" if identity.get('media_type')=='tv' else ''
    if identity.get('episode'):episode+=f" 第 {identity['episode']} 集"
    size=payload.get('size',0)
    info=('%.2f GB'%(size/1024**3)) if size>=1024**3 else ('%.1f MB'%(size/1024**2))
    text='<b>见微 · 新资源入库</b>\n\n<b>'+html.escape(title)+((' ('+year+')') if year else '')+'</b>'+html.escape(episode)
    score=metadata.get('vote_average')
    text+='\n'+(('评分 %.1f · '%score) if score else '')+info+' · 已入库'
    genres=' / '.join(x.get('name','') for x in metadata.get('genres',[])[:3])
    if genres:text+='\n'+html.escape(genres)
    overview=(metadata.get('overview') or '内容已完成刮削与资源校验。').strip()
    text+='\n\n'+html.escape(overview[:280])+('…' if len(overview)>280 else '')
    text+='\n\n<i>打开见微，继续这一段故事。</i>'
    return text

def bot_call(token,method,body,files=None):
    if not re.fullmatch(r'\d{5,20}:[A-Za-z0-9_-]{20,100}',token):raise UpstreamError('机器人 Token 格式不正确',permanent=True)
    with httpx.Client(timeout=25,follow_redirects=False,trust_env=False) as client:
        try:r=client.post('https://api.telegram.org/bot'+token+'/'+method,data=body,files=files)
        except httpx.HTTPError as e:raise UpstreamError('频道通知连接失败') from e
    try:data=r.json()
    except ValueError as e:raise UpstreamError('频道通知暂未返回有效结果') from e
    if not data.get('ok'):
        delay=int((data.get('parameters') or {}).get('retry_after',120))
        raise UpstreamError('频道发送未成功，请检查机器人频道权限或稍后重试',r.status_code,delay,r.status_code in (401,403))
    return data.get('result')

def one():
    settings=db.setting('notifications',{})
    if not settings.get('enabled'):return False
    token=unseal(db.setting('notification_secret','')).get('token','')
    channel=settings.get('channel','')
    if not token or not channel:return False
    with db.tx() as c:
        row=c.execute("SELECT * FROM notification_outbox WHERE state='pending' AND next_run<=now() AND (lease_until IS NULL OR lease_until<now()) ORDER BY next_run FOR UPDATE SKIP LOCKED LIMIT 1").fetchone()
        if not row:return False
        c.execute("UPDATE notification_outbox SET lease_until=now()+interval '2 minutes' WHERE id=%s",(row['id'],))
    try:
        payload=row['payload']
        directory=config.ROOT/'metadata'/digest(media.asset_key(payload['identity']))
        current=directory/'metadata.json'
        metadata=json.loads(current.read_text(encoding='utf-8')) if current.is_file() else media.metadata(payload['identity'],payload['title'])
        body={'chat_id':channel,'parse_mode':'HTML','disable_notification':str(settings.get('silent',False)).lower()}
        if settings.get('view_url'):body['reply_markup']=json.dumps({'inline_keyboard':[[{'text':'打开见微 · 查看资源','url':settings['view_url']}]]})
        poster=directory/'poster.jpg'
        if poster.is_file():
            body['caption']=caption(payload,metadata)
            with poster.open('rb') as f:sent=bot_call(token,'sendPhoto',body,{'photo':('poster.jpg',f,'image/jpeg')})
        else:
            body['text']=caption(payload,metadata)
            sent=bot_call(token,'sendMessage',body)
        with db.tx() as c:
            delivered={'message_id':sent.get('message_id'),'channel_username':sent.get('chat',{}).get('username'),'photo':bool(sent.get('photo'))}
            c.execute("UPDATE notification_outbox SET state='sent',sent_at=now(),lease_until=NULL,error='',payload=payload||%s WHERE id=%s",(Jsonb({'delivery':delivered}),row['id']))
            db.audit('channel_notification','入库频道播报已发送',row['job_id'],conn=c)
    except Exception as e:
        delay=max(60,getattr(e,'retry_after',0),min(21600,30*2**min(row['attempts']+1,9)))
        with db.tx() as c:c.execute("UPDATE notification_outbox SET attempts=attempts+1,state=%s,next_run=now()+%s*interval '1 second',lease_until=NULL,error=%s WHERE id=%s",('failed' if row['attempts']>=7 or getattr(e,'permanent',False) else 'pending',delay,redacted_error(e),row['id']))
        db.audit('channel_notification_error',redacted_error(e),row['job_id'])
    return True

class Settings(BaseModel):
    enabled:bool=False
    channel:str=Field(default='',max_length=100)
    token:str=Field(default='',max_length=200)
    view_url:str=Field(default='',max_length=500)
    silent:bool=False
    bot_name:str=Field(default='见微 · 媒体管家',max_length=64)
    bot_description:str=Field(default='求片、追新与入库播报。管理操作请打开见微 Mini App，身份与权限由用户管理系统验证。',max_length=512)

def install(app,admin):
    @app.post('/api/notifications/configure-bot',dependencies=[Depends(admin)])
    def configure_bot():
        cfg=db.setting('notifications',{});token=unseal(db.setting('notification_secret','')).get('token','')
        if not token:raise HTTPException(409,'请先绑定机器人')
        bot=bot_call(token,'getMe',{})
        bot_call(token,'setMyName',{'name':cfg.get('bot_name') or '见微 · 媒体管家','language_code':'zh'})
        bot_call(token,'setMyDescription',{'description':cfg.get('bot_description') or '见微媒体管家：求片、追新与资源入库播报。管理操作请使用见微 Mini App。','language_code':'zh'})
        bot_call(token,'setMyShortDescription',{'short_description':'见微 · 资源如期入库，更新及时送达。','language_code':'zh'})
        # Do not add commands without implementing a handler or replace another
        # bot's existing commands / webhook / Mini App menu.
        chat=bot_call(token,'getChat',{'chat_id':cfg['channel']}) if cfg.get('channel') else {}
        db.save_setting('notification_bot_status',{'username':bot.get('username'),'channel_title':chat.get('title'),'configured_at':__import__('time').time()})
        return {'ok':True,'username':bot.get('username'),'channel_title':chat.get('title')}

    class Preview(BaseModel):job_id:uuid.UUID
    @app.post('/api/notifications/preview-send',dependencies=[Depends(admin)])
    def preview_send(body:Preview):
        with db.tx() as c:
            job=c.execute("SELECT * FROM jobs WHERE id=%s AND state='completed'",(body.job_id,)).fetchone()
            if not job:raise HTTPException(409,'仅允许发送已核实完成的入库记录')
            enqueue(c,job,force=True)
        return {'ok':True,'message':'已提交真实入库示例到绑定频道'}

    @app.get('/api/notifications',dependencies=[Depends(admin)])
    def settings():
        config=db.setting('notifications',{})
        with db.tx() as c:rows=c.execute("SELECT id,job_id,state,attempts,error,sent_at,payload->'delivery' AS delivery FROM notification_outbox ORDER BY next_run DESC LIMIT 50").fetchall()
        return {'settings':config,'configured':bool(db.setting('notification_secret')),'items':rows}

    @app.put('/api/notifications',dependencies=[Depends(admin)])
    def save(body:Settings):
        if body.channel and not re.fullmatch(r'(@[A-Za-z][A-Za-z0-9_]{4,50}|-100\d{5,20})',body.channel):raise HTTPException(400,'请输入频道 @名称或 -100 开头的频道编号')
        if body.view_url:
            from .security import endpoint
            endpoint(body.view_url)
            if not body.view_url.startswith('https://'):raise HTTPException(400,'查看链接需要 HTTPS')
        if body.token:db.save_setting('notification_secret',seal({'token':body.token}))
        db.save_setting('notifications',body.model_dump(exclude={'token'}))
        db.audit('notification_config','频道播报设置已更新，机器人凭据不回显')
        return {'ok':True}

    @app.post('/api/notifications/test',dependencies=[Depends(admin)])
    def test():
        cfg=db.setting('notifications',{})
        token=unseal(db.setting('notification_secret','')).get('token','')
        if not cfg.get('channel') or not token:raise HTTPException(409,'请先填写频道与机器人凭据')
        bot=bot_call(token,'getMe',{})
        member=bot_call(token,'getChatMember',{'chat_id':cfg['channel'],'user_id':str(bot['id'])})
        if member.get('status') not in ('administrator','creator'):raise HTTPException(400,'请将机器人设为频道管理员并允许发布消息')
        if member.get('status')!='creator' and not member.get('can_post_messages'):raise HTTPException(400,'机器人没有频道发布权限，请启用发布消息')
        return {'ok':True,'bot':bot.get('username'),'can_post':member.get('can_post_messages',member.get('status')=='creator')}
