"""Approval remains upstream; this policy only gates local dispatch."""
from typing import Literal
from fastapi import Depends,HTTPException
from pydantic import BaseModel,Field
from psycopg.types.json import Jsonb
from . import db,sync

class Policy(BaseModel):
    mode:Literal['auto','manual']='auto'
    hold_unstarted:bool=False
    reconcile_enabled:bool=True
    reconcile_seconds:int=Field(default=120,ge=60,le=3600)

def install(app,admin):
    @app.put('/api/sync/dispatch',dependencies=[Depends(admin)])
    def save(body:Policy):
        if body.hold_unstarted and body.mode!='manual':raise HTTPException(400,'仅等待操作模式可将尚未执行的求片放入等待区')
        held=0
        with db.tx() as c:
            c.execute("SELECT pg_advisory_xact_lock(hashtextextended('request-dispatch-policy',0))")
            c.execute('INSERT INTO settings(key,value) VALUES(%s,%s) ON CONFLICT(key) DO UPDATE SET value=excluded.value,updated_at=now()',('request_dispatch',Jsonb({'mode':body.mode,'reconcile_enabled':body.reconcile_enabled,'reconcile_seconds':body.reconcile_seconds})))
            if body.hold_unstarted:
                held=c.execute("UPDATE jobs j SET state='blocked',context=context||'{\"dispatch_hold\":true,\"_resume_state\":\"searching\"}',updated_at=now() WHERE state='searching' AND progress=0 AND archived_at IS NULL AND NOT cancel_requested AND NOT(context ? 'candidate') AND (lease_until IS NULL OR lease_until<now()) AND EXISTS(SELECT 1 FROM requests r WHERE r.job_id=j.id AND r.status IN ('accepted','downloading')) RETURNING *").fetchall()
                for job in held:sync.workflow.emit(c,job,'searching',0,'等待管理员匹配已有网盘资源或执行下载；尚未下单')
                held=len(held)
            db.audit('request_dispatch','求片同步执行策略已更新；下载中任务和现有已分派任务保持原状态',details={'mode':body.mode,'held':held},conn=c)
        return {'ok':True,'dispatch_policy':sync.dispatch_policy(),'held':held,'message':'已保存。等待操作记录需逐条选择匹配网盘或执行下载；改回自动也不会静默放行旧的等待记录。'}
