"""Independent account enable switch and gateway participation; no forced revoke."""
import uuid
from fastapi import Depends,HTTPException
from pydantic import BaseModel
from psycopg.types.json import Jsonb
from . import db

class Switch(BaseModel):
    enabled:bool|None=None
    playback_enabled:bool|None=None
    receive_mirror:bool|None=None


def install(app,admin):
    @app.put('/api/gateway/accounts/{cid}/participation',dependencies=[Depends(admin)])
    def update(cid:uuid.UUID,body:Switch):
        with db.tx() as c:
            row=c.execute("SELECT * FROM connectors WHERE id=%s AND kind='openlist' FOR UPDATE",(cid,)).fetchone()
            if not row or row['config'].get('deleting') or row['config'].get('deleted'):raise HTTPException(404,'账号不存在或已移除')
            if row['config'].get('playback_helper_for'):raise HTTPException(409,'TV读取通道由主账号控制，请修改主账号')
            cfg=dict(row['config'])
            for key in ('playback_enabled','receive_mirror'):
                value=getattr(body,key)
                if value is not None:cfg[key]=value
            enabled=row['enabled'] if body.enabled is None else body.enabled
            c.execute('UPDATE connectors SET enabled=%s,config=%s WHERE id=%s',(enabled,Jsonb(cfg),cid))
            c.execute('DELETE FROM link_cache WHERE connector_id=%s',(cid,))
            db.audit('account_pool','网盘连接与新播放调度开关已更新；既有外部直链无法强制撤销',cid,conn=c)
        return {'ok':True,'message':'开关已生效，新请求不再分配到关闭账号；已签发直链由供应商有效期和实际Emby事件管理'}
