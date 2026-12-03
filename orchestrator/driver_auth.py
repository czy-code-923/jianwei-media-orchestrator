"""Use the installed driver's QR flow; never render vendor status HTML."""
import json,re,uuid
from typing import Literal
from fastapi import Depends,HTTPException
from pydantic import BaseModel,Field
from . import db,cloud
from .adapters import UpstreamError

class Start(BaseModel):
    name:str=Field(min_length=1,max_length=100)
    mount_path:str=Field(min_length=2,max_length=100)
    driver:Literal['QuarkTV','UCTV']='QuarkTV'
    accept_driver_exchange:bool=False

class Finish(BaseModel):
    accept_driver_exchange:bool=False

def image(status):
    found=re.search(r'data:image/(?:jpeg|png);base64,[A-Za-z0-9+/=]{32,700000}',str(status))
    return found[0] if found else ''

def install(app,admin):
    @app.post('/api/cloud/auth/driver/start',dependencies=[Depends(admin)])
    def start(body:Start):
        if not body.accept_driver_exchange:raise HTTPException(400,'请先核实并接受已安装驱动的授权兑换方式')
        with cloud.Control() as ctl:
            if body.driver not in ctl.drivers():raise HTTPException(409,'当前安装的 OpenList 没有此扫码驱动，请使用已支持的授权方式或升级驱动后重试')
            existing=any(x['mount_path']==body.mount_path for x in ctl.storages())
        result=cloud.save({'name':body.name,'mount_path':body.mount_path,'driver':body.driver,'addition':{} if existing else {'root_folder_id':'0','link_method':'download'}})
        with cloud.Control() as ctl:
            row=next((x for x in ctl.storages() if x['mount_path']==body.mount_path),None)
            if existing and row and row.get('status')!='work':
                # A stale query token makes Init retry the expired code forever.
                # The user's explicit show-QR action starts a fresh login ticket;
                # do not reinitialize it again before the user has scanned it.
                addition=json.loads(row['addition']) if isinstance(row.get('addition'),str) else dict(row.get('addition') or {})
                addition.update(query_token='',refresh_token='')
                data={k:v for k,v in row.items() if k not in ('status','modified','disabled')}
                data['addition']=json.dumps(addition)
                try:ctl.call('POST','storage/update',json=data)
                except UpstreamError:
                    # Init deliberately reports the QR as its status error.
                    # Confirm persisted QR state before treating it as failure.
                    persisted=next((x for x in ctl.storages() if x['mount_path']==body.mount_path),None)
                    if not persisted or not image(persisted.get('status','')):raise
                current=ctl.storages();cloud.snapshot(current)
                row=next((x for x in current if x['mount_path']==body.mount_path),None)
        qr=image(row.get('status','') if row else '')
        return result|{'image':qr,'state':'ready' if result.get('stage')=='ready' else 'waiting' if qr else 'authorization_required','message':'请用对应网盘 App 扫码并确认，然后点击“已扫码，完成授权”。TV 驱动仅用于读取与播放，不支持上传或转存；驱动授权兑换可能使用其声明的第三方服务。' if qr else result['message']}

    @app.post('/api/cloud/auth/driver/{cid}',dependencies=[Depends(admin)])
    @app.post('/api/cloud/auth/driver/{cid}/finish',dependencies=[Depends(admin)])
    def finish(cid:uuid.UUID,body:Finish):
        if not body.accept_driver_exchange:raise HTTPException(400,'请确认接受已安装 OpenList 驱动的授权兑换服务，再完成授权')
        with db.tx() as c:r=c.execute("SELECT * FROM connectors WHERE id=%s AND kind='openlist'",(cid,)).fetchone()
        if not r or r['config'].get('driver') not in ('QuarkTV','UCTV'):raise HTTPException(404,'扫码驱动账号不存在')
        # Reinitialization reuses the persisted query token; no repeated QR login.
        result=cloud.save({'name':r['name'],'mount_path':r['config']['root'],'driver':r['config']['driver'],'addition':{}})
        return result|{'state':result.get('stage','authorization_required')}
