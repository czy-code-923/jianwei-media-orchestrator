"""115 授权向导：二维码在本后台展示，成功后立即挂载并验证目录。"""
import base64
import time
import uuid
import httpx
from fastapi import Depends,HTTPException
from pydantic import BaseModel,Field
from . import db,cloud
from .security import seal,unseal

class Start(BaseModel):
    name:str=Field(min_length=1,max_length=100)
    mount_path:str=Field(min_length=2,max_length=100)
    source:str=Field(default='qandroid',pattern=r'^(web|android|ios|tv|alipaymini|wechatmini|qandroid)$')


def vendor(method,url,**kwargs):
    try:
        with httpx.Client(timeout=35,trust_env=False,follow_redirects=False) as client:
            response=client.request(method,url,**kwargs)
            if response.status_code!=200:raise HTTPException(502,'115 授权接口暂不可用，请稍后重试')
            data=response.json()
            if data.get('state') not in (True,1):raise HTTPException(409,'115 要求重新验证账号；请在官方 App 处理提示后再继续')
            return data.get('data',{})
    except httpx.HTTPError:raise HTTPException(502,'115 授权网络暂未连通')


def install(app,admin):
    @app.post('/api/cloud/auth/115/start',dependencies=[Depends(admin)])
    def start(body:Start):
        from .security import cloud_path
        cloud_path(body.mount_path)
        token=vendor('GET','https://qrcodeapi.115.com/api/1.0/web/1.0/token/')
        session=uuid.uuid4();data=body.model_dump()|{'token':token,'expires':int(time.time())+300,'next_poll':0,'state':'waiting'}
        db.save_setting('cloud_auth:'+str(session),seal(data))
        with httpx.Client(timeout=25,trust_env=False,follow_redirects=False) as client:
            response=client.get('https://qrcodeapi.115.com/api/1.0/mac/1.0/qrcode',params={'uid':token['uid']})
            if response.status_code!=200 or len(response.content)>512000 or not response.headers.get('content-type','').startswith('image/'):raise HTTPException(502,'115 二维码图片暂不可用')
        return {'id':str(session),'image':'data:image/png;base64,'+base64.b64encode(response.content).decode(),'expires_in':300,'state':'waiting'}

    @app.post('/api/cloud/auth/115/{sid}/check',dependencies=[Depends(admin)])
    @app.post('/api/cloud/auth/{sid}/check',dependencies=[Depends(admin)])
    def check(sid:uuid.UUID):
        key='cloud_auth:'+str(sid)
        with db.tx() as c:
            row=c.execute('SELECT value FROM settings WHERE key=%s FOR UPDATE',(key,)).fetchone()
            if not row:raise HTTPException(404,'授权会话不存在')
            data=unseal(row['value'])
            if data.get('state')=='ready':return {'state':'ready','message':'已接入并验证目录','connector_id':data['connector_id']}
            if data.get('state')=='authorization_required':return {'state':'authorization_required','message':'挂载已保存，目录验证失败；请检查官方 App 的账号验证提示后更新授权','connector_id':data['connector_id']}
            if data['expires']<time.time():return {'state':'expired','message':'二维码已过期；已授权成功的账号不受影响'}
            if data.get('state')=='finishing':return {'state':'finishing','message':'正在保存挂载并验证，请稍后刷新账号卡片'}
            if data.get('poll_until',0)>time.time():return {'state':data.get('state','waiting'),'message':'正在等待115扫码状态，请勿重复点击'}
            if data.get('next_poll',0)>time.time():return {'state':data.get('state','waiting'),'message':'等待扫码或确认'}
            data['next_poll']=time.time()+3
            poll_owner=str(uuid.uuid4());data['poll_owner']=poll_owner;data['poll_until']=time.time()+40
            from psycopg.types.json import Jsonb
            c.execute('UPDATE settings SET value=%s WHERE key=%s',(Jsonb(seal(data)),key))
        if data.get('state')=='finishing':return {'state':'finishing','message':'正在保存挂载并验证，请稍后刷新账号卡片'}
        token=data['token']
        try:status=vendor('GET','https://qrcodeapi.115.com/get/status/',params={k:token[k] for k in ('uid','time','sign')})
        finally:
            with db.tx() as c:
                saved=c.execute('SELECT value FROM settings WHERE key=%s FOR UPDATE',(key,)).fetchone();latest=unseal(saved['value'])
                if latest.get('poll_owner')==poll_owner:
                    latest['poll_until']=0
                    if str(locals().get('status',{}).get('status'))=='2':latest['state']='finishing'
                    c.execute('UPDATE settings SET value=%s WHERE key=%s',(Jsonb(seal(latest)),key))
            data['poll_until']=0
        code=int(status.get('status',-9))
        if code!=2:return {'state':{0:'waiting',1:'scanned',-1:'expired',-2:'cancelled'}.get(code,'verification'),'message':{0:'等待扫码',1:'已扫码，请在 115 App 确认',-1:'二维码过期',-2:'登录已取消'}.get(code,'请在官方 App 检查账号验证提示')}
        data['state']='finishing';db.save_setting(key,seal(data))
        try:
            result=cloud.save({'name':data['name'],'mount_path':data['mount_path'],'driver':'115 Cloud','addition':{'qrcode_token':token['uid'],'qrcode_source':data['source'],'root_folder_id':'0'}})
        except Exception:
            data['state']='verification';db.save_setting(key,seal(data))
            raise HTTPException(409,'扫码已确认，但驱动兑换或挂载验证失败；请在账号卡片查看验证提示，不要重复新增连接')
        data['state']=result.get('stage','verification');data['connector_id']=result['connector_id'];data.pop('token',None)
        db.save_setting(key,seal(data))
        return result|{'state':data['state']}
