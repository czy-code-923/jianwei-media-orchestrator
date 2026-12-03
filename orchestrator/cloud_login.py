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
AUTH_FIELD=re.compile(r'cookie|token|password|secret|credential|bduss|stoken|username|user_name|client_id',re.I)

class Credentials(BaseModel):
    addition:dict=Field(default_factory=dict)

def account(cid):
    with db.tx() as c:row=c.execute("SELECT * FROM connectors WHERE id=%s AND kind='openlist'",(cid,)).fetchone()
    if not row or row['config'].get('deleting') or row['config'].get('deleted'):raise HTTPException(404,'有效网盘账号不存在')
    return row

def install(app,admin):
    @app.get('/api/cloud/accounts/{cid}/authorization',dependencies=[Depends(admin)])
    def guide(cid:uuid.UUID):
        row=account(cid);driver=row['config'].get('driver','')
        with cloud.Control() as ctl:definition=ctl.drivers().get(driver,{})
        label,url,docs=next((v for k,v in LOGIN.items() if k in driver.lower()),('当前网盘','','https://openlistteam.github.io/docs/guide/drivers/'))
        fields=[{'name':x['name'],'label':x['name'],'required':bool(x.get('required'))} for x in definition.get('additional',[]) if AUTH_FIELD.search(x['name'])]
        return {'driver':driver,'provider':label,'login_url':url,'docs_url':docs,'fields':fields,'managed':bool(row['config'].get('managed_cloud')),'read_only':bool(row['config'].get('read_only')),
          'instructions':['在新标签打开网盘官网并登录。','Chrome 按 F12 → Network（网络），刷新网盘页面并打开文件列表。','选择网盘自身域名下的目录接口请求，在 Request Headers 中复制驱动要求的 Cookie；不要复制 OpenList 管理令牌。','返回本窗口粘贴到对应密码框并保存，系统加密更新原挂载并测试目录；原配置与其他账号保留。'],
          'note':'不会跨网站自动读取浏览器Cookie。仅填写已安装驱动声明的字段；不支持Cookie的驱动继续使用OAuth/令牌。普通夸克读写与TV只读挂载独立，登录成功不代表会员下载权限完整。'}

    @app.post('/api/cloud/accounts/{cid}/credentials',dependencies=[Depends(admin)])
    def update(cid:uuid.UUID,body:Credentials):
        row=account(cid)
        if not row['config'].get('managed_cloud'):raise HTTPException(409,'外部OpenList账号请在其原管理页更新网盘登录；此处只保存连接令牌')
        if not body.addition or any(not AUTH_FIELD.search(k) or not isinstance(v,str) or len(v)>32768 for k,v in body.addition.items()):raise HTTPException(400,'仅允许驱动声明的登录字段，单项最多32KB')
        try:return cloud.save({'name':row['name'],'mount_path':row['config']['root'],'driver':row['config']['driver'],'addition':body.addition})
        except ValueError:raise HTTPException(400,'请按当前驱动声明填写授权字段，原挂载类型不能替换') from None
