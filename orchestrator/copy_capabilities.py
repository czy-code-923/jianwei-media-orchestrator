"""Pair capabilities, not vendor-wide promises. New accounts join at runtime."""
from . import db

def pair(source,target):
    a,b=source['config'],target['config']
    if source['id']==target['id']:return {'method':'same_account','state':'unnecessary','label':'同账号，无需跨盘副本'}
    if not source['enabled'] or not target['enabled']:return {'method':'disabled','state':'paused','label':'账号已停用，未执行测试'}
    if b.get('read_only') or b.get('playback_helper_for') or b.get('provider_capabilities',{}).get('no_upload'):return {'method':'none','state':'unsupported','label':'目标为只读通道，不接收副本'}
    if a.get('driver')==b.get('driver')=='115 Cloud':
        from .share_mirrors import ready
        return {'method':'share115' if ready(source) else 'cloud115','state':'candidate','label':'115短期分享转存 / 散列秒传，需此方向校验'}
    return {'method':'server','state':'not_native','label':'暂无已验证的原生跨账号秒传；显式VPS复制备用'}

def matrix():
    rows=[r for r in db.connectors('openlist',enabled=False) if not r['config'].get('playback_helper_for') and not r['config'].get('deleted')]
    with db.tx() as c:proofs=c.execute("SELECT s.connector_id AS source,t.target_id,t.updated_at,t.context,t.state FROM replica_tasks t JOIN resources s ON s.id=t.source_id WHERE t.state IN ('completed','expired') ORDER BY t.updated_at DESC").fetchall()
    with db.tx() as c:checks=c.execute("SELECT value,updated_at FROM settings WHERE key LIKE 'copy-proof:%' ORDER BY updated_at DESC").fetchall()
    items=[]
    for a in rows:
        for b in rows:
            value=pair(a,b)
            proof=next((p for p in proofs if p['source']==a['id'] and p['target_id']==b['id'] and p['context'].get('verified') and p['context'].get('method') in ('cloud115','share115')),None)
            check=next((p for p in checks if p['value'].get('source')==str(a['id']) and p['value'].get('target')==str(b['id']) and p['value'].get('range_verified') is True and p['value'].get('hash_verified') is True and p['value'].get('method') in ('cloud115','share115')),None)
            if check and (not proof or check['updated_at']>proof['updated_at']):proof={'updated_at':check['updated_at'],'context':check['value']}
            items.append({'source':str(a['id']),'target':str(b['id']),**value,'verified':bool(proof),'verified_at':proof['updated_at'] if proof else None,'verified_method':proof['context'].get('method') if proof else ''})
    return {'accounts':[{'id':str(r['id']),'name':r['name'],'driver':r['config'].get('driver'),'enabled':r['enabled']} for r in rows],'items':items,
            'note':'成功记录证明该方向及样本当时通过，不代表所有文件/套餐永久可用。未接入账号或其他驱动不冒充已验证。相同STRM与媒体身份复用，不重复刮削。'}

def install(app,admin):
    from fastapi import Depends
    @app.get('/api/cloud/copy-capabilities',dependencies=[Depends(admin)])
    def get_matrix():return matrix()
