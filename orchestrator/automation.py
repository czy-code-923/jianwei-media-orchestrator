"""Bounded automation controls shared by private web and administrator Mini App."""
import time
from fastapi import Depends,HTTPException
from pydantic import BaseModel,Field
from psycopg.types.json import Jsonb
from . import db,recognition

DEFAULTS={'auto_import':False,'scan_enabled':True,'window_enabled':True,'scan_window_start':0,'scan_window_end':24,'scan_spacing_seconds':30,'scan_pages_per_hour':120,'scan_seconds':21600,'rss_seconds':900,'api_seconds':21600,'max_downloads':2,'people_images':True,'people_budget_mib':32,'alert_enabled':False,'admin_chat_id':''}

def settings():return DEFAULTS|{'workflow_concurrency':1,'recognition_concurrency':1,'transfer_concurrency':1,'max_downloads':int(db.setting('policy',{}).get('max_active',2))}|db.setting('automation',{})

class Settings(BaseModel):
    workflow_concurrency:int=Field(default=1,ge=1,le=4)
    recognition_concurrency:int=Field(default=1,ge=1,le=3)
    transfer_concurrency:int=Field(default=1,ge=1,le=2)
    auto_import:bool=False
    scan_enabled:bool=True
    window_enabled:bool=True
    people_images:bool=True
    people_budget_mib:int=Field(default=32,ge=1,le=16384)
    scan_window_start:int=Field(default=0,ge=0,le=23)
    scan_window_end:int=Field(default=24,ge=0,le=24)
    scan_spacing_seconds:int=Field(default=30,ge=15,le=3600)
    scan_pages_per_hour:int=Field(default=120,ge=1,le=120)
    scan_seconds:int=Field(default=21600,ge=3600,le=604800)
    rss_seconds:int=Field(default=900,ge=600,le=604800)
    api_seconds:int=Field(default=21600,ge=3600,le=604800)
    max_downloads:int=Field(default=2,ge=1,le=4)
    alert_enabled:bool=False
    admin_chat_id:str=Field(default='',max_length=30,pattern=r'^$|^[1-9][0-9]{4,20}$')

def snapshot(row):return [row['path'],row['size'],row['provider_hash'],row['identity']]

def in_window(cfg=None,hour=None):
    cfg=cfg or settings()
    if not cfg['window_enabled']:return True
    if hour is None:
        from datetime import datetime
        from zoneinfo import ZoneInfo
        hour=datetime.now(ZoneInfo(db.system().get('timezone','Asia/Shanghai'))).hour
    start,end=cfg['scan_window_start'],cfg['scan_window_end']
    return start==end or (start<=hour<end if start<end else hour>=start or hour<end)

def one():
    from .background_budget import busy
    if busy():return False
    cfg=settings()
    if not cfg['auto_import'] or db.system()['paused'] or not in_window(cfg):return False
    if time.time()-db.setting('automation_last_submit',0)<60:return False
    with db.tx() as c:
        c.execute('SELECT pg_advisory_xact_lock(67922151)')
        if c.execute("SELECT 1 FROM resource_automation WHERE state IN ('queued','running')").fetchone():return False
        rows=c.execute("""SELECT * FROM resources WHERE available AND retired_at IS NULL AND emby_item_id=''
          AND connector_id IS NOT NULL AND coalesce((labels->>'automation_retry_at')::bigint,0)<extract(epoch FROM now()) AND (labels->'automation_snapshot' IS DISTINCT FROM jsonb_build_array(path,size,provider_hash,identity,4))
          ORDER BY updated_at LIMIT 100""").fetchall()
    db.save_setting('automation_last_submit',int(time.time()))
    if not rows:return False
    lanes=max(1,min(3,int(cfg.get('recognition_concurrency',1))));submitted=False
    for index in range(lanes):
        part=rows[index::lanes]
        if not part:continue
        result=recognition.submit(recognition.AutoOrganize(ids=[r['id'] for r in part]),automatic=True)
        if result.get('id'):
            submitted=True;db.audit('auto_import','增量索引已发现新文件或身份变化，提交安全识别与入库',result['id'],{'count':len(part)})
    return submitted

def install(app,admin):
    @app.get('/api/automation',dependencies=[Depends(admin)])
    def view():
        from . import queue_capacity,people
        with db.tx() as c:
            cursors=c.execute('SELECT count(*) AS directories,min(last_success) AS oldest_success,max(last_success) AS newest_success,min(next_run) AS next_run,count(*) FILTER (WHERE failures>0) AS failed FROM index_cursors').fetchone()
            accounts=c.execute("SELECT a.id,a.name,count(i.path) AS directories,min(i.next_run) AS next_run,max(i.last_success) AS last_success,count(*) FILTER (WHERE i.failures>0) AS failed FROM connectors a LEFT JOIN index_cursors i ON i.connector_id=a.id WHERE a.kind='openlist' AND a.enabled GROUP BY a.id,a.name ORDER BY a.name").fetchall()
        with db.tx() as c:alerts=c.execute("SELECT id,category,entity,message,created_at FROM audit WHERE category IN ('replica_error','subtitles_error','task_error','channel_notification_error','recognition_manual','recognition_error','worker_error','index_error','source_error','sync_error','gateway_failover','subscription_error') ORDER BY id DESC LIMIT 12").fetchall()
        return {'settings':settings(),'queue':queue_capacity.snapshot(settings()),'storage':people.capacity(),'index':cursors,'accounts':accounts,'paused':db.system()['paused'],'last_submit':db.setting('automation_last_submit',0),'alert':db.setting('automation_last_alert',{}),'alerts':alerts}
    @app.put('/api/automation',dependencies=[Depends(admin)])
    def save(body:Settings):
        db.save_setting('automation',body.model_dump())
        db.save_setting('policy',db.setting('policy',{})|{'max_active':body.max_downloads})
        db.save_setting('system',db.system()|{'index_interval':body.scan_seconds})
        with db.tx() as c:
            c.execute("UPDATE index_cursors SET next_run=least(next_run,now()+%s*interval '1 second')",(body.scan_seconds,))
            c.execute("UPDATE jobs SET next_run=now() WHERE state='downloading' AND last_error LIKE '下载并发达到预算%%' AND archived_at IS NULL")
        db.audit('automation_settings','自动入库、检查间隔和运行时下载并发已更新；不恢复取消任务')
        return {'ok':True}

def alert_one():
    """Private administrator alerts are separate from public library announcements."""
    cfg=settings();last=db.setting('automation_last_alert',{})
    if not cfg['alert_enabled'] or not cfg['admin_chat_id'] or time.time()<last.get('next_run',0):return False
    from .notifications import bot_call
    from .security import unseal,redacted_error
    token=unseal(db.setting('notification_secret','')).get('token','')
    if not token:return False
    with db.tx() as c:
        rows=c.execute("""SELECT a.id,a.category,a.message FROM audit a WHERE a.id>%s AND a.created_at>now()-interval '1 day'
          AND a.category IN ('replica_error','subtitles_error','task_error','channel_notification_error','recognition_manual','recognition_error','worker_error','index_error','source_error','sync_error','subscription_error')
          AND (a.category<>'recognition_manual' OR EXISTS(SELECT 1 FROM resources r WHERE r.id::text=a.entity AND r.available AND r.retired_at IS NULL
            AND r.emby_item_id='' AND r.labels->'recognition'->>'state'='manual' AND r.labels->'recognition'->>'reason'=a.message))
          ORDER BY a.id LIMIT 10""",(int(last.get('last_id',0)),)).fetchall()
    if not rows:return False
    text='见微 · 自动化待处理\n\n'+'\n\n'.join('['+x['category']+'] '+x['message'][:200] for x in rows)+'\n\n请在 Mini App 的媒体管家查看任务、资源识别批次或告警。'
    try:
        bot_call(token,'sendMessage',{'chat_id':cfg['admin_chat_id'],'text':text,'disable_notification':'false'})
        db.save_setting('automation_last_alert',{'last_id':rows[-1]['id'],'next_run':int(time.time())+900,'sent_at':int(time.time()),'error':''})
    except Exception as e:db.save_setting('automation_last_alert',last|{'next_run':int(time.time())+max(900,int(getattr(e,'retry_after',900))),'error':redacted_error(e)})
    return True
