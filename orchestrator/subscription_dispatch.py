"""Subscription defaults are independent of approved media request dispatch."""
from typing import Literal
from fastapi import Depends
from pydantic import BaseModel
from . import db

def policy():return {'mode':'auto'}|db.setting('subscription_dispatch',{})

def mode(value):return value.get('execution_mode') or policy()['mode']

class Policy(BaseModel):
    mode:Literal['auto','manual']='auto'

def install(app,admin):
    @app.get('/api/subscriptions/dispatch-policy',dependencies=[Depends(admin)])
    def get():return policy()
    @app.put('/api/subscriptions/dispatch-policy',dependencies=[Depends(admin)])
    def save(body:Policy):
        db.save_setting('subscription_dispatch',body.model_dump());db.audit('subscription_dispatch','追新匹配后的执行默认值已保存；求片策略和既有任务快照不变')
        return {'ok':True,'message':'已保存。新任务使用新默认值，已有等待确认的任务需单独执行。'}
