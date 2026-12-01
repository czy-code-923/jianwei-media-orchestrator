"""Provider-specific onboarding. OAuth results stay on the private control plane."""
import base64
import hashlib
import io
import secrets
import time
import uuid
from urllib.parse import urlencode,urlsplit
import httpx
from fastapi import Depends,HTTPException
from fastapi.responses import HTMLResponse
from pydantic import BaseModel,Field
from psycopg.types.json import Jsonb
from . import db,cloud
from .security import seal,unseal,cloud_path

PROVIDERS={
 'google':{'driver':'GoogleDrive','authorize':'https://accounts.google.com/o/oauth2/v2/auth','token':'https://oauth2.googleapis.com/token','scope':'https://www.googleapis.com/auth/drive'},
 'onedrive':{'driver':'Onedrive','authorize':'https://login.microsoftonline.com/common/oauth2/v2.0/authorize','token':'https://login.microsoftonline.com/common/oauth2/v2.0/token','scope':'offline_access Files.ReadWrite.All'},
 'aliyun':{'driver':'AliyundriveOpen'}}

class Start(BaseModel):
    provider:str=Field(pattern=r'^(google|onedrive|aliyun)$')
    name:str=Field(min_length=1,max_length=100)
    mount_path:str=Field(min_length=2,max_length=100)
    client_id:str=Field(default='',max_length=500)
    client_secret:str=Field(default='',max_length=1000)
    callback_uri:str=Field(default='',max_length=1000)
    online_app:bool=False

def call(method,url,**kw):
    try:
        with httpx.Client(timeout=30,trust_env=False,follow_redirects=False) as client:
            response=client.request(method,url,**kw)
            if response.status_code!=200:raise HTTPException(409,'授权服务暂未完成请求，请检查应用设置或稍后重试')
            return response.json(),dict(response.cookies)
    except (httpx.HTTPError,ValueError):raise HTTPException(502,'授权服务暂不可用')

def qr_image(text):
    import qrcode
    import qrcode.image.svg
    output=io.BytesIO();qrcode.make(text,image_factory=qrcode.image.svg.SvgPathImage).save(output)
    return 'data:image/svg+xml;base64,'+base64.b64encode(output.getvalue()).decode()

def callback_uri(uri):
    parsed=urlsplit(uri)
    if parsed.scheme!='http' or parsed.hostname not in ('127.0.0.1','localhost') or parsed.port not in (13000,13100) or parsed.query or parsed.fragment or parsed.username:
        raise HTTPException(400,'请从内网网页总控发起 OAuth，回调使用本机 13000 / 13100 端口')
    if parsed.path not in ('/api/v2/admin/media-manager/api/cloud/oauth/callback','/api/cloud/oauth/callback'):
        raise HTTPException(400,'OAuth 回调路径不正确')
    return uri

def finish(key,data):
    if data.get('state') in ('ready','authorization_required'):return {'state':data['state'],'connector_id':data['connector_id'],'message':'已保存授权并验证目录' if data['state']=='ready' else '授权已保存，目录验证需处理'}
    addition=data['addition'];provider=data['provider']
    result=cloud.save({'name':data['name'],'mount_path':data['mount_path'],'driver':PROVIDERS[provider]['driver'],'addition':addition})
    data['state']=result['stage'];data['connector_id']=result['connector_id']
    for field in ('addition','client_secret','verifier','cookies'):data.pop(field,None)
    db.save_setting(key,seal(data))
    return result|{'state':data['state']}

def install(app,admin):
    @app.post('/api/cloud/oauth/start',dependencies=[Depends(admin)])
    def start(body:Start):
        cloud_path(body.mount_path)
        if body.mount_path=='/':raise HTTPException(400,'每个账号使用独立挂载目录')
        sid=uuid.uuid4();key='cloud_oauth:'+str(sid)
        data=body.model_dump()|{'state':'waiting','expires':time.time()+600,'next_poll':0}
        if body.provider=='aliyun':
            if not body.online_app:raise HTTPException(400,'请确认使用 OpenList 公共授权应用，或在高级驱动配置填写自己的应用令牌')
            response,cookies=call('GET','https://api.oplist.org/alicloud/requests',params={'driver_txt':'alicloud_qr','server_use':'true','client_uid':'','client_key':''})
            if not response.get('sid') or not str(response.get('text','')).startswith('https://'):raise HTTPException(502,'阿里云盘没有返回有效授权二维码')
            data|={'provider_sid':response['sid'],'cookies':cookies,'expires':time.time()+180}
            db.save_setting(key,seal(data))
            return {'id':str(sid),'state':'waiting','image':qr_image(response['text']),'message':'使用阿里云盘 App 扫码确认，随后自动保存并验证目录'}
        if not body.client_id:raise HTTPException(409,'此 OAuth 接入需要你的应用 Client ID；可在高级驱动中使用已有刷新令牌')
        redirect=callback_uri(body.callback_uri);verifier=secrets.token_urlsafe(48)
        data['verifier']=verifier
        params={'client_id':body.client_id,'redirect_uri':redirect,'response_type':'code','scope':PROVIDERS[body.provider]['scope'],'state':str(sid),
                'code_challenge':base64.urlsafe_b64encode(hashlib.sha256(verifier.encode()).digest()).decode().rstrip('='),'code_challenge_method':'S256'}
        if body.provider=='google':params|={'access_type':'offline','prompt':'consent'}
        db.save_setting(key,seal(data))
        return {'id':str(sid),'state':'waiting','authorize_url':PROVIDERS[body.provider]['authorize']+'?'+urlencode(params),'message':'打开官方授权页，确认后自动返回并接入'}

    @app.get('/api/cloud/oauth/callback')
    def callback(state:uuid.UUID,code:str='',error:str=''):
        key='cloud_oauth:'+str(state)
        with db.tx() as c:
            row=c.execute('SELECT value FROM settings WHERE key=%s FOR UPDATE',(key,)).fetchone()
            if not row:raise HTTPException(404,'授权会话不存在')
            data=unseal(row['value'])
            if data.get('state') in ('ready','authorization_required'):return HTMLResponse('<meta charset="utf-8"><p>授权已处理，请返回媒体管家查看结果。</p>',headers={'Cache-Control':'no-store','Referrer-Policy':'no-referrer'})
            if data['expires']<time.time() or data['state']!='waiting':raise HTTPException(409,'授权会话已过期或正在处理，请返回后台重新发起')
            if error or not code or len(code)>4096:raise HTTPException(409,'授权被取消或未返回有效授权码')
            data['state']='exchanging';c.execute('UPDATE settings SET value=%s WHERE key=%s',(Jsonb(seal(data)),key))
        provider=data['provider'];params={'client_id':data['client_id'],'code':code,'grant_type':'authorization_code','redirect_uri':data['callback_uri'],'code_verifier':data['verifier']}
        if data['client_secret']:params['client_secret']=data['client_secret']
        try:
            token,_=call('POST',PROVIDERS[provider]['token'],data=params)
            if not token.get('refresh_token'):raise HTTPException(409,'未返回长期刷新令牌，请检查应用配置与离线访问授权')
            data['addition']={'refresh_token':token['refresh_token'],'client_id':data['client_id'],'client_secret':data['client_secret'],'use_online_api':False}
            if provider=='onedrive':data['addition']|={'redirect_uri':data['callback_uri'],'region':'global','root_folder_path':'/'}
            else:data['addition']['root_folder_id']='root'
            data['state']='authorized';db.save_setting(key,seal(data))
            finish(key,data)
        except Exception:
            latest=unseal(db.setting(key))
            if latest['state']=='exchanging':latest['state']='failed';db.save_setting(key,seal(latest))
            raise HTTPException(409,'授权或目录验证尚未完成，请返回后台查看；应用配置有误时重新发起')
        return HTMLResponse('<meta charset="utf-8"><p>授权已加密保存，请返回媒体管家查看账号验证结果。</p>',headers={'Cache-Control':'no-store','Referrer-Policy':'no-referrer','Content-Security-Policy':"default-src 'none'"})

    @app.post('/api/cloud/oauth/{sid}',dependencies=[Depends(admin)])
    def status(sid:uuid.UUID):
        key='cloud_oauth:'+str(sid)
        with db.tx() as c:
            row=c.execute('SELECT value FROM settings WHERE key=%s FOR UPDATE',(key,)).fetchone()
            if not row:raise HTTPException(404,'授权会话不存在')
            data=unseal(row['value'])
            if data['state'] in ('ready','authorization_required'):return finish(key,data)
            if data['expires']<time.time():return {'state':'expired','message':'授权已过期，请重新发起；已有账号不受影响'}
            if data['state']=='failed':return {'state':'failed','message':'授权未完成，请检查应用设置后重新发起'}
            if data.get('next_poll',0)>time.time():return {'state':'waiting','message':'等待扫码或官方授权确认'}
            data['next_poll']=time.time()+4;c.execute('UPDATE settings SET value=%s WHERE key=%s',(Jsonb(seal(data)),key))
        if data['state']=='authorized':return finish(key,data)
        if data['state']=='exchanging':return {'state':'finishing','message':'正在兑换授权并保存，请稍后查看账号卡片'}
        if data['provider']!='aliyun':return {'state':'waiting','message':'等待官方授权确认并返回本机回调'}
        info,_=call('GET','https://openapi.aliyundrive.com/oauth/qrcode/'+data['provider_sid']+'/status')
        if info.get('status')!='LoginSuccess':return {'state':'waiting','message':'已扫码，等待手机确认' if info.get('status')=='ScanSuccess' else '等待阿里云盘 App 扫码确认'}
        with db.tx() as c:
            current=unseal(c.execute('SELECT value FROM settings WHERE key=%s FOR UPDATE',(key,)).fetchone()['value'])
            if current['state']!='waiting':return {'state':'finishing','message':'正在兑换授权并保存'}
            data['state']='exchanging';c.execute('UPDATE settings SET value=%s WHERE key=%s',(Jsonb(seal(data)),key))
        try:token,_=call('GET','https://api.oplist.org/alicloud/callback',params={'code':data['provider_sid'],'grant_type':'authorization_code'},cookies=data['cookies'])
        except Exception:
            data['state']='failed';db.save_setting(key,seal(data));raise
        if not token.get('refresh_token'):raise HTTPException(409,'阿里云盘未返回有效刷新令牌，请重新授权')
        data['addition']={'refresh_token':token['refresh_token'],'use_online_api':True,'root_folder_id':'root','drive_type':'resource','remove_way':'trash'}
        data['state']='authorized';db.save_setting(key,seal(data))
        return finish(key,data)
