"""Short-lived, recipient-bound 115 shares. Never wait for copies in playback."""
import re,time,uuid
from fastapi import Depends,HTTPException
from pydantic import BaseModel,Field
from psycopg.types.json import Jsonb
from . import db,replicas,cloud_mirrors
from .feeds import Share115
from .adapters import Deferred,UpstreamError
from .security import seal,unseal,redacted_error
from .mirror_runtime import timed

def status(account):
    value=db.setting('share-copy:'+str(account),{})
    return {'state':value.get('state','unverified'),'verified_at':value.get('verified_at',0),'error':value.get('error',''),
            'agreement_url':'https://115.com/storage/allfiles?cid=0&mode=wangpan',
            'protocol_url':'https://cdnres.115.com/site/static/plug/public_share/protocol_share.html'}

def ready(account):return status(account['id'])['state']=='ready'

def create(task,source,account):
    """A committed intent prevents blind re-creation after an uncertain POST."""
    generation=task.get('context',{}).get('share_generation')
    owner_key=str(task['id'])+(':'+generation if generation else '')
    with db.tx() as c:
        saved=c.execute('SELECT * FROM cloud_share_receipts WHERE owner_key=%s',(owner_key,)).fetchone()
    if saved:
        if not saved['secret']:raise UpstreamError('分享创建回执不确定，请在115核对后手动重试；未重复创建',permanent=True)
        return saved
    ctx=task.setdefault('context',{});proof=ctx.get('share_source_proof',{})
    signature=[str(source['id']),str(account['id']),source['path'],source['size'],source['provider_hash']]
    if proof.get('signature')==signature and 0<=time.time()-proof.get('at',0)<10 and str(proof.get('fid','')).isdigit():
        api,fid=Share115(account),proof['fid']
    else:
        api,fid=timed(task,'source',cloud_mirrors.file_info,source,account)
        if task.get('task_id',True) is not None:
            cloud_mirrors.checkpoint(task,ctx,share_source_proof={'signature':signature,'fid':fid,'at':time.time()})
    rid=uuid.uuid4()
    # Single task lease is already held by the caller. Persist before the POST.
    with db.tx() as c:
        c.execute("INSERT INTO cloud_share_receipts(id,owner_key,connector_id,task_id,source_id,state) VALUES(%s,%s,%s,%s,%s,'intent')",(rid,owner_key,account['id'],task.get('task_id',task['id']),source['id']))
    try:
        result=timed(task,'submit',api.request,'POST','/share/send',data={'file_ids':fid,'ignore_warn':1,'is_asc':1,'order':'file_name','share_duration':1})
    except Deferred:
        # account_slot rejected before sending; this is safe to attempt later.
        with db.tx() as c:c.execute("DELETE FROM cloud_share_receipts WHERE id=%s AND state='intent' AND secret=''",(rid,))
        raise
    except UpstreamError as e:
        if e.status==4100001:db.save_setting('share-copy:'+str(account['id']),{'state':'needs_confirmation','error':'请在115本人确认首次分享协议，再返回验证'})
        raise
    value=result.get('data') or result;code=str(value.get('share_code',''));password=str(value.get('receive_code',''))
    if not re.fullmatch(r'[A-Za-z0-9]{5,30}',code) or not re.fullmatch(r'[A-Za-z0-9]{4,12}',password):raise UpstreamError('分享创建缺少有效回执，需人工核对，未重复创建',permanent=True)
    with db.tx() as c:
        return c.execute("UPDATE cloud_share_receipts SET secret=%s,state='created',file_id=%s,expires_at=now()+interval '1 day',next_run=now()+interval '2 minutes' WHERE id=%s RETURNING *",(seal({'share_code':code,'receive_code':password}),fid,rid)).fetchone()

def restrict(receipt,account,target):
    if receipt['state']!='created':return
    who=cloud_mirrors.upload_identity(target)
    Share115(account).request('POST','/share/updateshare',data={'share_code':unseal(receipt['secret'])['share_code'],'share_duration':1,'auto_renewal':0,'access_user_ids':who['userid'],'receive_user_limit':1})
    with db.tx() as c:c.execute("UPDATE cloud_share_receipts SET state='restricted' WHERE id=%s",(receipt['id'],))

def revoke(receipt,account):
    Share115(account).request('POST','/share/updateshare',data={'share_code':unseal(receipt['secret'])['share_code'],'action':'cancel'})
    with db.tx() as c:c.execute("UPDATE cloud_share_receipts SET state='revoked',secret='',lease_until=NULL,error='' WHERE id=%s",(receipt['id'],))

def prepare_receipt(task,source,origin,target):
    # Keep the source account's info/send/restriction on the same pooled HTTP
    # thread. The target's independent empty-directory check can overlap the
    # complete source preparation; receive still requires both to succeed.
    receipt=create(task,source,origin)
    timed(task,'submit',restrict,receipt,origin,target)
    return receipt

def prepare_copy(task,source,origin,target,api,remote):
    """Different accounts can prepare independently under their own API gates.

    Both results are observed even on failure. Durable mkdir/share intents and
    receipts survive either side completing first; an uncertain POST is never
    replayed blindly. One fixed executor avoids leaking per-copy HTTP pools.
    """
    from contextvars import copy_context
    from .mirror_runtime import prepare,prepare_pool
    directory=prepare_pool.submit(copy_context().run,timed,task,'directory',prepare,task,source,target,api)
    sharing=prepare_pool.submit(copy_context().run,prepare_receipt,task,source,origin,target)
    errors=[]
    try:
        cid=directory.result()
        cloud_mirrors.checkpoint(task,task['context'],target_cid=cid,remote=remote)
    except Exception as error:errors.append(error)
    try:sharing.result()
    except Exception as error:errors.append(error)
    if errors:raise errors[0]

def destination_listing(task,source,origin,api):
    def read():return timed(task,'verify',api.request,'GET','/files',params={'aid':1,'cid':task['context']['target_cid'],'offset':0,'limit':20,'format':'json'})
    if task['context'].get('share_receive_intent'):return read()
    # A reserved directory's bounded empty check and the source account's
    # idempotent share preparation are independent. Observe BOTH completions
    # before releasing the task lease; receive still waits for all checks.
    from contextvars import copy_context
    from .mirror_runtime import prepare_pool
    destination=prepare_pool.submit(copy_context().run,read)
    sharing=prepare_pool.submit(copy_context().run,prepare_receipt,task,source,origin,api.row)
    errors=[];value=None
    try:value=destination.result()
    except Exception as error:errors.append(error)
    try:sharing.result()
    except Exception as error:errors.append(error)
    if errors:raise errors[0]
    return value

def step(task,source,origin,target):
    ctx=task['context'];api=Share115(target)
    from .mirror_directories import folder as owned_folder
    folder=owned_folder(task,target)
    name=__import__('posixpath').basename(source['path']);remote=folder+'/'+name
    if not ctx.get('target_cid'):
        prepare_copy(task,source,origin,target,api,remote)
    if ctx.get('fresh_directory_cid')==ctx['target_cid'] and 0<=time.time()-ctx.get('fresh_directory_at',0)<30 and not ctx.get('share_receive_intent'):
        ctx['share_empty_checked']=True
    # The exact destination is checked first on every uncertain receive replay.
    if ctx.get('share_receive_intent') or not ctx.get('share_empty_checked'):
        listing=destination_listing(task,source,origin,api)
        if 'path' in listing:
            from .path_repair import native_path
            if native_path(target,listing,name,str(api.addition.get('root_folder_id') or '0'))!=remote:
                raise UpstreamError('副本目录位置已改变，请恢复或重新绑定；未写入猜测路径',permanent=True)
        entries=listing.get('data')
        if not isinstance(entries,list):raise UpstreamError('副本目录快照无效')
        exact=[x for x in entries if x.get('fid') and x.get('n')==name and int(x.get('s',-1))==source['size'] and str(x.get('sha','')).lower()==source['provider_hash'].lower()]
        if len(exact)==1:
            from .mirror_runtime import save_copy_proof
            ctx.update(remote=remote,remote_fid=str(exact[0]['fid']),cloud_received=True,
                       remote_pickcode=exact[0].get('pc') or exact[0].get('pick_code') or exact[0].get('pickcode'),
                       native_copy_proof=save_copy_proof(task,source,target,remote,exact[0]['fid']))
            replicas.update(task,'verifying',ctx,0);return
        if entries:raise UpstreamError('副本目录有不一致文件，未覆盖',permanent=True)
        if ctx.get('share_receive_intent'):
            elapsed=time.time()-ctx['share_receive_intent']
            if elapsed>600:raise UpstreamError('转存回执超过十分钟未确认，请人工核对；未重复提交',permanent=True)
            from .mirror_runtime import urgent
            # A fresh successful receive commonly becomes visible on the next
            # provider-paced read. Do not add five idle seconds to that path;
            # long uncertain receipts get less frequent polling instead.
            delay=2 if urgent.get() and elapsed<15 else 5 if elapsed<60 else 30
            raise Deferred('等待网盘确认转存，保留主盘播放',retry_after=delay)
        ctx['share_empty_checked']=True;cloud_mirrors.checkpoint(task,ctx)
    receipt=create(task,source,origin)
    timed(task,'submit',restrict,receipt,origin,target)
    def intent():
        ctx['share_receive_intent']=int(time.time());cloud_mirrors.checkpoint(task,ctx)
    receive=api.receive_app if ctx.get('share_receive_protocol','web')=='app' else api.receive
    response=timed(task,'submit',receive,unseal(receipt['secret']),receipt['file_id'],ctx['target_cid'],before_send=intent)
    # Keep the original provider receipt encrypted for diagnosing a positive
    # envelope with an empty destination. It is not proof of a usable copy.
    cloud_mirrors.checkpoint(task,ctx,share_received=True,share_receive_receipt=seal(response))

def cleanup_one():
    with db.tx() as c:
        r=c.execute("SELECT s.* FROM cloud_share_receipts s LEFT JOIN replica_tasks t ON t.id=s.task_id WHERE s.secret<>'' AND s.state<>'revoked' AND s.next_run<=now() AND (s.lease_until IS NULL OR s.lease_until<now()) AND (s.task_id IS NULL OR t.state IN ('completed','failed','expired') OR s.expires_at<now()) ORDER BY s.created_at FOR UPDATE OF s SKIP LOCKED LIMIT 1").fetchone()
        if not r:return False
        c.execute("UPDATE cloud_share_receipts SET lease_until=now()+interval '2 minutes' WHERE id=%s",(r['id'],))
    account=next((x for x in db.connectors('openlist',enabled=False) if x['id']==r['connector_id']),None)
    try:
        if not account:raise UpstreamError('来源账号已移除，分享按供应商有效期到期',permanent=True)
        revoke(r,account)
    except Exception as e:
        delay=max(15,getattr(e,'retry_after',0)) if isinstance(e,Deferred) else min(21600,60*2**min(r['attempts'],8))
        with db.tx() as c:c.execute("UPDATE cloud_share_receipts SET lease_until=NULL,attempts=attempts+1,error=%s,next_run=now()+%s*interval '1 second' WHERE id=%s",(redacted_error(e),delay,r['id']))
    return True

class Probe(BaseModel):
    resource_id:uuid.UUID
    confirm_share:bool=Field(default=False,strict=True)

def install(app,admin):
    @app.get('/api/connectors/{cid}/share-copy',dependencies=[Depends(admin)])
    def get_status(cid:uuid.UUID):
        with db.tx() as c:files=c.execute("SELECT id,path,size FROM resources WHERE connector_id=%s AND available AND verified_at IS NOT NULL AND provider_hash<>'' AND size<=1073741824 ORDER BY size LIMIT 50",(cid,)).fetchall()
        return status(cid)|{'probe_files':files}
    @app.post('/api/connectors/{cid}/share-copy',dependencies=[Depends(admin)])
    def probe(cid:uuid.UUID,body:Probe):
        if not body.confirm_share:raise HTTPException(400,'请确认所选为你有权分享的验证文件，将临时创建分享并立即撤销')
        with db.tx() as c:r=c.execute('SELECT * FROM resources WHERE id=%s AND connector_id=%s AND available AND verified_at IS NOT NULL',(body.resource_id,cid)).fetchone()
        if not r or not r['provider_hash'] or r['size']>1024**3:raise HTTPException(409,'请选择本账号已校验、1GiB以内且有强散列的自有验证文件')
        account=next((a for a in db.connectors('openlist') if a['id']==cid and a['config'].get('driver')=='115 Cloud'),None)
        if not account:raise HTTPException(409,'来源需为已授权的115 Cloud账号')
        with db.tx() as c:
            c.execute('SELECT pg_advisory_xact_lock(hashtextextended(%s,129))',(str(cid),))
            if db.setting('share-probe:'+str(cid),{}).get('queued'):return {'state':'queued'}
            db.save_setting('share-probe:'+str(cid),{'resource_id':str(r['id']),'id':str(uuid.uuid4()),'queued':True})
            db.save_setting('share-copy:'+str(cid),{'state':'queued'})
        db.audit('share_probe','已排队自有文件的短期分享创建与撤销验证',cid)
        return {'state':'queued'}

def probe_one():
    for a in db.connectors('openlist'):
        key='share-probe:'+str(a['id']);request=db.setting(key,{})
        if not request.get('queued'):continue
        with db.tx() as c:
            if not c.execute('SELECT pg_try_advisory_xact_lock(67922126) AS ok').fetchone()['ok']:return False
            r=c.execute('SELECT * FROM resources WHERE id=%s AND connector_id=%s AND available',(uuid.UUID(request['resource_id']),a['id'])).fetchone()
            if not r:db.save_setting(key,request|{'queued':False});return True
            try:
                receipt=create({'id':uuid.UUID(request['id']),'task_id':None},r,a)
                revoke(receipt,a)
                db.save_setting('share-copy:'+str(a['id']),{'state':'ready','verified_at':int(time.time())})
                db.save_setting(key,request|{'queued':False})
            except Deferred:return True
            except Exception as e:
                db.save_setting('share-copy:'+str(a['id']),{'state':'needs_confirmation' if getattr(e,'status',0)==4100001 else 'failed','error':redacted_error(e)})
                db.save_setting(key,request|{'queued':False})
        return True
    return False
