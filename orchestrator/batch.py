"""Bounded per-item actions reuse the single-item transition and audit rules."""
import uuid
from typing import Literal
from fastapi import Depends,HTTPException
from pydantic import BaseModel,Field
from . import db
from .security import redacted_error

class JobBatch(BaseModel):
    ids:list[uuid.UUID]=Field(min_length=1,max_length=100)
    action:Literal['execute','cancel','retry','archive','restore','purge']
    confirm:str=''

class SubscriptionBatch(BaseModel):
    ids:list[uuid.UUID]=Field(min_length=1,max_length=100)
    action:Literal['check','pause','resume','archive','restore']

class OperationBatch(BaseModel):
    ids:list[uuid.UUID]=Field(min_length=1,max_length=100)
    action:Literal['archive','restore','purge']
    confirm:str=''

def run(ids,action,handler):
    items=[]
    for ident in dict.fromkeys(ids):
        try:
            result=handler(ident,action)
            items.append({'id':str(ident),'state':'skipped' if result.get('skipped') else 'submitted','message':result.get('message','已提交')})
        except HTTPException as error:
            items.append({'id':str(ident),'state':'skipped' if error.status_code==409 else 'failed','message':str(error.detail)[:300]})
        except Exception as error:
            items.append({'id':str(ident),'state':'failed','message':redacted_error(error)})
    summary={state:sum(x['state']==state for x in items) for state in ('submitted','skipped','failed')}
    db.audit('batch_action','已完成有界批量操作，单条失败不影响其他记录',details={'action':action,**summary})
    return {'ok':True,'items':items,**summary}

def install(app,admin,subscription_action):
    # Resolve the registered callbacks once; both transports share exactly the
    # same lifecycle guards rather than writing a second set of SQL mutations.
    paths={'execute':'/api/jobs/{jid}/execute','cancel':'/api/jobs/{jid}/cancel','retry':'/api/jobs/{jid}/retry','archive':'/api/jobs/{jid}/{action}','restore':'/api/jobs/{jid}/{action}'}
    callbacks={action:next(r.endpoint for r in app.routes if getattr(r,'path','')==path and 'POST' in getattr(r,'methods',set())) for action,path in paths.items()}
    purge=next(r.endpoint for r in app.routes if getattr(r,'path','')=='/api/jobs/{jid}' and 'DELETE' in getattr(r,'methods',set()))
    def job_action(ident,action):
        if action=='purge':return purge(ident)
        return callbacks[action](ident,action) if action in ('archive','restore') else callbacks[action](ident)
    @app.post('/api/batch/jobs',dependencies=[Depends(admin)])
    def jobs(body:JobBatch):
        if body.action=='purge' and body.confirm!='清理记录':raise HTTPException(400,'请输入清理记录确认，仅清理回收站任务记录')
        return run(body.ids,body.action,job_action)
    @app.post('/api/batch/subscriptions',dependencies=[Depends(admin)])
    def subscriptions(body:SubscriptionBatch):return run(body.ids,body.action,subscription_action)
    operation=next(r.endpoint for r in app.routes if getattr(r,'path','')=='/api/operations/{oid}/{action}' and 'POST' in getattr(r,'methods',set()))
    @app.post('/api/batch/operations',dependencies=[Depends(admin)])
    def operations(body:OperationBatch):
        if body.action=='purge' and body.confirm!='清理记录':raise HTTPException(400,'请输入清理记录确认，仅清理归档处理记录')
        return run(body.ids,body.action,lambda ident,action:operation(ident,action,body.confirm))
