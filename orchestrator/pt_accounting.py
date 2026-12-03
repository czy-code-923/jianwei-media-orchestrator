"""Tracker accounting estimates are distinct from downloader byte counters."""
import time,uuid
from datetime import datetime
from zoneinfo import ZoneInfo
from psycopg.types.json import Jsonb
from . import db
from .adapters import Deferred

FACTORS={'FREE':0,'_2X_FREE':0,'2XFREE':0,'2X_FREE':0,'PERCENT_50':.5,'PERCENT_70':.3,'NORMAL':1,'_2X':1}

def billing_source(row,rows=None):
    rows=rows or {};return rows.get(row['config'].get('download_site_id'),row)

def estimate(row,candidate):
    cfg=row['config'];discount=str(candidate.get('discount','UNKNOWN')).upper()
    factor=FACTORS.get(discount,1)
    if candidate.get('download_factor') is not None:
        try:factor=max(0,min(1,float(candidate['download_factor'])))
        except (ValueError,TypeError):factor=1
    end=candidate.get('discount_until')
    try:expired=bool(end and float(end)<=time.time()+int(cfg.get('free_buffer_seconds',1800)))
    except (ValueError,TypeError):expired=True
    if expired:factor=1
    if cfg.get('seedbox_accounting'):factor=1
    return {'factor':factor,'estimated_bytes':int(int(candidate.get('size',0))*factor),'discount':discount,'seedbox_accounting':bool(cfg.get('seedbox_accounting')),'expiry_risk':expired,'mode':cfg.get('download_cost_mode','allow')}

def blocked_reason(row,candidate):
    e=estimate(row,candidate)
    if e['factor'] and e['mode']=='free_only':return '此下载来源按盒子IP计费，不享受Free；仅免费策略禁止自动下单' if e['seedbox_accounting'] else '优惠未确认、非免费或即将到期；仅免费策略禁止自动下单'
    if e['factor'] and e['mode']=='budget' and float(row['config'].get('metered_daily_gb',0))<=0:return '本站计费下载预算为0，已阻止下单；可在下载源调度设置每日预算'
    return ''

def refresh(row):
    if row['kind']!='mteam':return {}
    key='pt_accounting:'+str(row['id']);cached=db.setting(key,{})
    if cached.get('checked_at',0)>time.time()-900:return cached
    from .adapters import adapter
    result=adapter(row).call('/api/member/profile') or {};count=result.get('memberCount') or {}
    uploaded=int(count.get('uploaded',0));downloaded=int(count.get('downloaded',0))
    data={'uploaded':uploaded,'downloaded':downloaded,'ratio':round(uploaded/downloaded,4) if downloaded else None,'checked_at':int(time.time()),'allow_download':result.get('allowDownload') is not False,'seedbox_promotion_excluded':bool((result.get('config') or {}).get('trackerDisableSeedbox'))}
    db.save_setting(key,data)
    if data['ratio'] is not None:
        with db.tx() as c:c.execute('UPDATE connectors SET config=config||%s WHERE id=%s',(Jsonb({'ratio_current':data['ratio'],'ratio_checked_at':data['checked_at']}),row['id']))
    return data

def admit(job,row,candidate,size):
    from . import sources
    billed=billing_source(row,sources.catalog());cfg=billed['config']
    if cfg.get('ratio_auto'):
        stats=refresh(billed)
        if stats.get('allow_download') is False:raise Deferred('站点已限制账号下载，请先处理站内提示',retry_after=3600)
        if stats.get('ratio') is not None and stats['ratio']<float(cfg.get('ratio_floor',0)):raise Deferred('站点实际分享率低于下载下限，未下单',retry_after=3600)
    info=estimate(billed,candidate|{'size':size});reason=blocked_reason(billed,candidate|{'size':size})
    if reason:raise Deferred(reason,retry_after=3600)
    if info['mode']!='budget':return info
    today=datetime.now(ZoneInfo('Asia/Shanghai')).date()
    key=f"{job['id']}:{billed['id']}:{today}"
    with db.tx() as c:
        # The billing account lock serializes API and linked RSS reservations.
        c.execute('SELECT id FROM connectors WHERE id=%s FOR UPDATE',(billed['id'],))
        used=c.execute("SELECT coalesce(sum(bytes),0) AS n FROM pt_download_reservations WHERE connector_id=%s AND (created_at AT TIME ZONE 'Asia/Shanghai')::date=%s AND job_key<>%s",(billed['id'],today,key)).fetchone()['n']
        if used+info['estimated_bytes']>float(cfg.get('metered_daily_gb',0))*1024**3:raise Deferred('本站今日计费下载预约已达预算，未下单；不清除已完成预约来伪造额度',retry_after=3600)
        c.execute('INSERT INTO pt_download_reservations(job_key,connector_id,bytes,proof) VALUES(%s,%s,%s,%s) ON CONFLICT(job_key) DO UPDATE SET bytes=greatest(pt_download_reservations.bytes,excluded.bytes),proof=excluded.proof',(key,billed['id'],info['estimated_bytes'],Jsonb(info)))
    return info

def usage(cid):
    with db.tx() as c:return c.execute("SELECT coalesce(sum(bytes),0) AS estimated_bytes,count(*) AS tasks FROM pt_download_reservations WHERE connector_id=%s AND (created_at AT TIME ZONE 'Asia/Shanghai')::date=(now() AT TIME ZONE 'Asia/Shanghai')::date",(cid,)).fetchone()
