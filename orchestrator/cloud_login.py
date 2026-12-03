"""Driver-declared credentials stay encrypted; login links never carry secrets."""
import re,uuid
from fastapi import Depends,HTTPException
from pydantic import BaseModel,Field
from . import cloud,db

LOGIN={
 'quark':('夸克网盘','https://pan.quark.cn/','https://openlistteam.github.io/docs/guide/drivers/quark.html'),
 '115':('115网盘','https://115.com/','https://openlistteam.github.io/docs/guide/drivers/115.html'),
 'uc':('UC网盘','https://drive.uc.cn/','https://openlistteam.github.io/docs/guide/drivers/uc.html'),
 'baidu':('百度网盘','https://pan.baidu.com/','https://openlistteam.github.io/docs/guide/drivers/baidu.html'),
 'aliyun':('阿里云盘','https://www.alipan.com/','https://openlistteam.github.io/docs/guide/drivers/aliyundrive_open.html'),
 'google':('Google Drive','https://drive.google.com/','https://openlistteam.github.io/docs/guide/drivers/googledrive.html'),
 'onedrive':('OneDrive','https://onedrive.live.com/','https://openlistteam.github.io/docs/guide/drivers/onedrive.html'),
 'pikpak':('PikPak','https://mypikpak.com/','https://openlistteam.github.io/docs/guide/drivers/pikpak.html'),
}
AUTH_FIELD=re.compile(r'cookie|token|password|secret|credential|bduss|stoken|username|user_name|client_id|api_key|access_key|private_key|sign_key|app_id|device_id',re.I)
LABELS={'cookie':'登录Cookie（完整一份）','username':'账号','user_name':'账号','password':'密码','refresh_token':'Refresh Token（账号刷新令牌）','access_token':'Access Token（访问令牌）','client_id':'Client ID（应用编号）','client_secret':'Client Secret（应用密钥）','bduss':'BDUSS（Cookie中的指定字段）','stoken':'STOKEN（Cookie中的指定字段）','qrcode_token':'扫码授权结果（非Cookie）'}

def auth_schema(definition,addition=None,driver=''):
    addition=addition or {};fields=[{'name':x['name'],'label':LABELS.get(x['name'],x['name']),'required':bool(x.get('required')),'configured':bool(addition.get(x['name']))} for x in definition.get('additional',[]) if AUTH_FIELD.search(x['name'])]
    names={x['name'] for x in fields};methods=[]
    cookies=[n for n in names if n.lower() in ('cookie','cookies')]
    if cookies:methods.append({'id':'cookie','label':'登录Cookie','fields':cookies,'note':'这里填写完整Cookie，不需要拆成多个框；留空保留已保存授权。'})
    parts=[n for n in names if n.lower() in ('bduss','stoken')]
    if parts:methods.append({'id':'cookie_parts','label':'指定Cookie字段','fields':parts,'note':'此驱动需要这些独立字段，不是重复填写完整Cookie。'})
    pair=[n for n in ('username','user_name','password') if n in names]
    if pair:methods.append({'id':'password','label':'账号密码','fields':pair,'note':'账号密码用于该网盘自己的登录，不是OpenList管理账号。'})
    tokens=[n for n in names if 'token' in n.lower() and not n.lower().startswith('qrcode')]
    if tokens:methods.append({'id':'token','label':'OAuth / 访问令牌','fields':sorted(tokens),'note':'令牌属于网盘授权；Client ID和Client Secret属于应用配置，不是多个Cookie。'})
    if driver in ('115 Cloud','QuarkTV','UCTV'):methods.append({'id':'qr','label':'手机扫码','fields':[],'note':'使用已有扫码向导自动保存结果，不手动拆分扫码令牌。'})
    if not methods:methods=[{'id':'advanced','label':'驱动凭据','fields':sorted(names),'note':'按安装驱动的字段定义填写，不把所有字段都当Cookie。'}]
    default='qr' if driver in ('QuarkTV','UCTV') else methods[0]['id']
    return {'fields':fields,'methods':methods,'default_method':default}

class Credentials(BaseModel):
    addition:dict=Field(default_factory=dict)

class Options(BaseModel):
    addition:dict=Field(default_factory=dict)

def account(cid):
    with db.tx() as c:row=c.execute("SELECT * FROM connectors WHERE id=%s AND kind='openlist'",(cid,)).fetchone()
    if not row or row['config'].get('deleting') or row['config'].get('deleted'):raise HTTPException(404,'有效网盘账号不存在')
    return row

def install(app,admin):
    @app.get('/api/cloud/accounts/{cid}/options',dependencies=[Depends(admin)])
    def options(cid:uuid.UUID):
        row=account(cid)
        if not row['config'].get('managed_cloud'):raise HTTPException(409,'外部挂载参数请在原OpenList后台维护')
        import json
        with cloud.Control() as ctl:
            definition=ctl.drivers().get(row['config']['driver'],{})
            storage=next((x for x in ctl.storages() if x['mount_path']==row['config']['root']),None)
        addition=json.loads(storage.get('addition') or '{}') if storage else {}
        return {'driver':row['config']['driver'],'fields':[x|{'value':addition.get(x['name'],x.get('default',''))} for x in definition.get('additional',[]) if not AUTH_FIELD.search(x['name'])]}

    @app.post('/api/cloud/accounts/{cid}/options',dependencies=[Depends(admin)])
    def save_options(cid:uuid.UUID,body:Options):
        row=account(cid)
        if not row['config'].get('managed_cloud'):raise HTTPException(409,'外部挂载参数请在原OpenList后台维护')
        if any(AUTH_FIELD.search(k) for k in body.addition):raise HTTPException(400,'登录字段请在授权登录中更新')
        try:return cloud.save({'name':row['name'],'mount_path':row['config']['root'],'driver':row['config']['driver'],'addition':body.addition})
        except ValueError:raise HTTPException(400,'驱动参数无效，请按页面声明填写') from None

    @app.get('/api/cloud/accounts/{cid}/authorization',dependencies=[Depends(admin)])
    def guide(cid:uuid.UUID):
        row=account(cid);driver=row['config'].get('driver','')
        with cloud.Control() as ctl:
            definition=ctl.drivers().get(driver,{})
            storage=next((x for x in ctl.storages() if x['mount_path']==row['config'].get('root')),None) if row['config'].get('managed_cloud') else None
        import json
        schema=auth_schema(definition,json.loads(storage.get('addition') or '{}') if storage else {},driver)
        label,url,docs=next((v for k,v in LOGIN.items() if k in driver.lower()),('当前网盘','','https://openlistteam.github.io/docs/guide/drivers/'))
        return {'driver':driver,'name':row['name'],'mount_path':row['config'].get('root','/'),'provider':label,'login_url':url,'docs_url':docs,**schema,'managed':bool(row['config'].get('managed_cloud')),'read_only':bool(row['config'].get('read_only')),
          'instructions':(['在新标签打开网盘官网并登录。','Chrome 按 F12 → Network（网络），刷新网盘页面并打开文件列表。','选择网盘自身域名下的目录接口请求，在 Request Headers 中复制驱动要求的 Cookie；不要复制 OpenList 管理令牌。','返回本窗口粘贴到对应密码框并保存，系统加密更新原挂载并测试目录；原配置与其他账号保留。'] if any(m['id'] in ('cookie','cookie_parts') for m in schema['methods']) else ['按当前驱动使用OAuth令牌、账号密码或扫码授权；此驱动不要求复制完整Cookie。','Client ID、Client Secret是应用凭据，Refresh Token是账号授权，不能互相替代。','首次OAuth接入可在“接入网盘”选择对应授权向导；已有授权在当前账号更新，留空保留。']),
          'note':'不会跨网站自动读取浏览器Cookie。仅填写已安装驱动声明的字段；不支持Cookie的驱动继续使用OAuth/令牌。普通夸克读写与TV只读挂载独立，登录成功不代表会员下载权限完整。'}

    @app.post('/api/cloud/accounts/{cid}/credentials',dependencies=[Depends(admin)])
    def update(cid:uuid.UUID,body:Credentials):
        row=account(cid)
        if not row['config'].get('managed_cloud'):raise HTTPException(409,'外部OpenList账号请在其原管理页更新网盘登录；此处只保存连接令牌')
        if not body.addition or any(not AUTH_FIELD.search(k) or not isinstance(v,str) or len(v)>32768 for k,v in body.addition.items()):raise HTTPException(400,'仅允许驱动声明的登录字段，单项最多32KB')
        try:return cloud.save({'name':row['name'],'mount_path':row['config']['root'],'driver':row['config']['driver'],'addition':body.addition})
        except ValueError:raise HTTPException(400,'请按当前驱动声明填写授权字段，原挂载类型不能替换') from None
