"""Host playback permissions require the user backend's current admin password."""
from fastapi import Depends,HTTPException
from pydantic import BaseModel,Field
from . import db,stream_proxy
from .adapters import adapter,ConfirmationRejected

class Relay(BaseModel):
    max_transfers:int=Field(default=2,ge=1,le=8)
    limit_kib:int=Field(default=20480,ge=256,le=102400)

class Server(BaseModel):
    video:bool=False
    audio:bool=False
    remux:bool=False
    hardware:bool=False
    password:str=Field(min_length=1,max_length=200)
    revision:str=Field(default='',max_length=100)

def upstream():
    rows=db.connectors('twilight')
    if not rows:raise HTTPException(409,'请先连接用户管理后台')
    return adapter(rows[0])

def install(app,admin):
    @app.get('/api/playback/relay',dependencies=[Depends(admin)])
    def get_relay():
        with db.tx() as c:live=c.execute('SELECT count(*) AS n,coalesce(sum(bytes),0) AS bytes FROM proxy_transfers WHERE expires_at>now()').fetchone()
        return stream_proxy.settings()|{'active_transfers':live['n'],'active_bytes':live['bytes']}

    @app.put('/api/playback/relay',dependencies=[Depends(admin)])
    def save_relay(body:Relay):
        db.save_setting('stream_proxy',body.model_dump());db.audit('proxy_budget','已调整流式代理并发和每连接带宽预算');return {'ok':True}

    @app.get('/api/playback/server',dependencies=[Depends(admin)])
    def get_server():return upstream().api('GET','/api/v2/integrations/media-playback-policy')

    @app.put('/api/playback/server',dependencies=[Depends(admin)])
    def save_server(body:Server):
        try:result=upstream().api('PUT','/api/v2/integrations/media-playback-policy',json=body.model_dump(),credential_confirmation=True)
        except ConfirmationRejected as error:raise HTTPException(403,error.safe_message) from error
        except Exception:raise HTTPException(400,'设置未完成，请检查当前管理员密码、硬件条件及用户后台版本')
        db.audit('server_playback','已提交服务器转码/remux/硬件策略，不保存管理员密码');return result
