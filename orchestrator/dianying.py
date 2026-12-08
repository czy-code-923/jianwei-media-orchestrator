"""TMDB navigation and normal UI; never impersonate a restricted SDK."""
import json,os,time
from datetime import datetime
from zoneinfo import ZoneInfo
import httpx
from . import db
from .adapters import Adapter,UpstreamError,Deferred,account_slot
from .security import unseal,seal
from .dian_codec import route

def validate_config(cfg):
    from fastapi import HTTPException
    value=dict(cfg)
    if value.get('url','https://m.dian115.com').rstrip('/')!='https://m.dian115.com':raise HTTPException(400,'癫影网页连接只允许站方域名')
    for key,default,low,high in [('interval_seconds',30,15,3600),('poll_seconds',1800,900,86400),('max_unlock_points',0,0,1000),('daily_unlocks',5,1,20),('daily_points',20,0,10000)]:
        n=value.get(key,default)
        if type(n) is not int or not low<=n<=high:raise HTTPException(400,'癫影间隔或积分预算超出允许范围')
        value[key]=n
    for key in ('allow_unlock','auto_signin'):
        if key in value and type(value[key]) is not bool:raise HTTPException(400,'开关必须为布尔值')
    return value|{'url':'https://m.dian115.com','allow_private':False,'concurrency':1}

def cookies(secret):
    values=secret.get('cookies')
    if not values and secret.get('cookies_json'):
        try:values=json.loads(secret['cookies_json'])
        except ValueError:raise UpstreamError('授权Cookie JSON无效',permanent=True) from None
    if not values and secret.get('cookie'):
        values=[{'name':v.split('=',1)[0].strip(),'value':v.split('=',1)[1].strip(),'domain':'m.dian115.com','path':'/','secure':True} for v in secret['cookie'].split(';') if '=' in v]
    if not values:raise UpstreamError('请在癫影网页连接中加密填写登录授权，网页登录不会自动同步到服务器',permanent=True)
    from .dian_browser import normalize_cookies
    try:return normalize_cookies(values)
    except ValueError as e:raise UpstreamError(str(e),permanent=True) from None

class Dianying(Adapter):
    def browser(self,action,identity=None,**kwargs):
        token=os.getenv('JW_BROWSER_TOKEN','')
        if len(token)<32:raise UpstreamError('隔离采集器尚未初始化，请检查采集器健康',permanent=True)
        ident=identity or {'media_type':'tv','media_id':1}
        if ident.get('source','tmdb')!='tmdb':raise UpstreamError('癫影网页按TMDB身份定位，请使用已确认的TMDB资料身份',permanent=True)
        body={'action':action,'media_type':ident['media_type'],'media_id':int(ident['media_id']),'season':int(ident.get('season') or 0),'cookies':cookies(self.secret),**kwargs}
        with account_slot(self.row),httpx.Client(timeout=85,trust_env=False) as client:
            try:r=client.post('http://collector:8087/collect',headers={'Authorization':'Bearer '+token},json=body)
            except httpx.HTTPError:raise Deferred('网页采集暂未完成；未重复解锁',retry_after=120) from None
        if r.status_code==429:raise Deferred('网页采集器忙，已合并等待',retry_after=30)
        if r.status_code!=200:
            try:message=str(r.json().get('detail','页面读取失败'))[:180]
            except ValueError:message='页面读取失败，请检查登录或采集器'
            raise UpstreamError(message,retry_after=3600,permanent=r.status_code in (401,403,409))
        return r.json()

    def test(self):return self.browser('test')

    def search(self,identity,title):
        values=self.browser('search',identity);out=[]
        for value in values.get('items',[])[:100]:
            if not value.get('size'):continue
            if not value.get('unlocked') and (not self.cfg.get('allow_unlock') or value['cost']>int(self.cfg.get('max_unlock_points',0))):continue
            out.append({'id':value['id'],'title':values['title']+' '+value['raw_title']+' '+value['scope']+' '+value['quality'],
                        'alt_title':values['title']+' '+value['scope'],'dian_scope':value['scope'],'size':value['size'],'seeders':1,'kind':'cloud_share',
                        'source':str(self.row['id']),'dian_unlocked':value['unlocked'],'dian_cost':value['cost'],
                        'page_url':route(identity['media_type'],int(identity['media_id']),int(identity.get('season') or 0))})
        return out

    def acquire(self,candidate,identity):
        cache_key='dian-acquire:'+str(self.row['id'])+':'+str(candidate['id'])
        cached=unseal(db.setting(cache_key,''))
        if cached.get('until',0)>time.time():return cached['url']
        # A previous successful acquisition already saved the encrypted link.
        # Reuse it for another episode; the share reader validates availability.
        with db.tx() as c:
            old=c.execute("""SELECT f.secret FROM jobs j JOIN feeds f ON f.id::text=j.context->>'dian_feed_id'
              WHERE j.context->'candidate'->>'source'=%s AND j.context->'candidate'->>'id'=%s
              AND f.config->>'deleted' IS DISTINCT FROM 'true' ORDER BY f.created_at DESC LIMIT 1""",(str(self.row['id']),str(candidate['id']))).fetchone()
        if old:
            saved=unseal(old['secret'])
            if saved.get('url'):return saved['url']
        day=datetime.now(ZoneInfo('Asia/Shanghai')).date().isoformat();key=candidate['id'];allowed=False
        if not candidate.get('dian_unlocked'):
            cost=int(candidate.get('dian_cost',0));limit=int(self.cfg.get('max_unlock_points',0))
            if not self.cfg.get('allow_unlock') or cost>limit:raise UpstreamError('自动解锁未授权或超出单次积分预算',permanent=True)
            with db.tx() as c:
                c.execute('SELECT pg_advisory_xact_lock(hashtextextended(%s,128))',(str(self.row['id']),))
                old=c.execute('SELECT * FROM dian_unlocks WHERE connector_id=%s AND candidate=%s',(self.row['id'],key)).fetchone()
                if old and old['state']=='complete':return unseal(old['secret'])['url']
                if not old:
                    used=c.execute('SELECT count(*) AS n,coalesce(sum(cost),0) AS points FROM dian_unlocks WHERE connector_id=%s AND day=%s',(self.row['id'],day)).fetchone()
                    if used['n']>=int(self.cfg.get('daily_unlocks',5)) or used['points']+cost>int(self.cfg.get('daily_points',20)):raise Deferred('癫影每日解锁预算已满',retry_after=21600)
                    c.execute("INSERT INTO dian_unlocks(connector_id,candidate,day,cost,state) VALUES(%s,%s,%s,%s,'intent')",(self.row['id'],key,day,cost));allowed=True
        # Uncertain prior attempts may only read, never blindly pay again.
        value=self.browser('acquire',identity,candidate=key,allow_unlock=allowed,max_points=int(self.cfg.get('max_unlock_points',0)))
        from .share_intake import normalize_link
        url,provider=normalize_link(value['url'])
        if provider['provider']!='115':raise UpstreamError('此网页来源暂只接已验证的115分享转存',permanent=True)
        with db.tx() as c:c.execute("UPDATE dian_unlocks SET state='complete',secret=%s WHERE connector_id=%s AND candidate=%s",(seal({'url':url}),self.row['id'],key))
        db.save_setting(cache_key,seal({'url':url,'until':int(time.time())+1800}))
        return url

def signin_one():
    day=datetime.now(ZoneInfo('Asia/Shanghai')).date().isoformat()
    for row in db.connectors('dianying'):
        if not row['config'].get('auto_signin'):continue
        key='dian-signin:'+str(row['id'])
        if db.setting(key,{}).get('day')==day:continue
        # A provider error waits for explicit retest/configuration, not a tight loop.
        db.save_setting(key,{'day':day,'state':'started'})
        try:
            result=Dianying(row).browser('signin');db.save_setting(key,{'day':day,'state':'completed','already':result.get('already',False)})
        except Exception:
            db.save_setting(key,{'day':day,'state':'review'})
            db.audit('dian_signin','癫影签到未完成，请检查网页授权；今日不自动重放',row['id'])
        return True
    return False
