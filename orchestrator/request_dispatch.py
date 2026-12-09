"""Approval remains upstream; this policy only gates local dispatch."""
from typing import Literal
from fastapi import Depends,HTTPException
from pydantic import BaseModel,Field
from psycopg.types.json import Jsonb
from . import db,sync,sources

class Policy(BaseModel):
    mode:Literal['auto','manual']='auto'
    hold_unstarted:bool=False
    reconcile_enabled:bool=True
    reconcile_seconds:int=Field(default=120,ge=60,le=3600)
    source_mode:Literal['auto','prefer','only']|None=None
    site_ids:list[str]|None=Field(default=None,max_length=100)
    apply_unstarted:bool=False

def install(app,admin):
    @app.put('/api/sync/dispatch',dependencies=[Depends(admin)])
    def save(body:Policy):
        if body.hold_unstarted and body.mode!='manual':raise HTTPException(400,'仅等待操作模式可将尚未执行的求片放入等待区')
        held=0
        with db.tx() as c:
            c.execute("SELECT pg_advisory_xact_lock(hashtextextended('request-dispatch-policy',0))")
            previous=sync.dispatch_policy()
            selection=sources.normalize({k:previous[k] for k in ('source_mode','site_ids')}|body.model_dump(include={'source_mode','site_ids'},exclude_none=True))
            rows=sources.catalog()
            if any(sid not in rows or rows[sid]['config'].get('deleted') or rows[sid]['config'].get('deleting') for sid in selection['site_ids']):raise HTTPException(409,'所选下载来源已移除，请刷新后重新选择')
            c.execute('INSERT INTO settings(key,value) VALUES(%s,%s) ON CONFLICT(key) DO UPDATE SET value=excluded.value,updated_at=now()',('request_dispatch',Jsonb({'mode':body.mode,'reconcile_enabled':body.reconcile_enabled,'reconcile_seconds':body.reconcile_seconds,**selection})))
            changed=[]
            if body.apply_unstarted:
                changed=c.execute("UPDATE jobs j SET policy=policy||%s,updated_at=now() WHERE (state='searching' OR state='blocked' AND context->>'dispatch_hold'='true' AND coalesce(context->>'_resume_state','searching')='searching') AND progress=0 AND archived_at IS NULL AND NOT cancel_requested AND NOT(context ?| array['candidate','selected_candidate','torrent_hash','dian_feed_id']) AND (lease_until IS NULL OR lease_until<now()) AND EXISTS(SELECT 1 FROM requests r WHERE r.job_id=j.id AND r.status IN ('accepted','downloading')) RETURNING id",(Jsonb(selection),)).fetchall()
            if body.hold_unstarted:
                held=c.execute("UPDATE jobs j SET state='blocked',context=context||'{\"dispatch_hold\":true,\"_resume_state\":\"searching\"}',updated_at=now() WHERE state='searching' AND progress=0 AND archived_at IS NULL AND NOT cancel_requested AND NOT(context ? 'candidate') AND (lease_until IS NULL OR lease_until<now()) AND EXISTS(SELECT 1 FROM requests r WHERE r.job_id=j.id AND r.status IN ('accepted','downloading')) RETURNING *").fetchall()
                for job in held:sync.workflow.emit(c,job,'searching',0,'等待管理员匹配已有网盘资源或执行下载；尚未下单')
                held=len(held)
            db.audit('request_dispatch','求片默认来源与执行策略已更新；已下单、已租用任务保持原来源',details={'mode':body.mode,'held':held,'source_updated':len(changed),**selection},conn=c)
        return {'ok':True,'dispatch_policy':sync.dispatch_policy(),'held':held,'source_updated':len(changed),'message':'已保存。来源用于后续新求片；勾选时更新未下单记录，仍保留等待状态。切回自动不会静默放行旧的等待记录。'}
