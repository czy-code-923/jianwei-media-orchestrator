"""Bounded native-copy tracing and directory preparation, separate from playback."""
import time,uuid,threading
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from contextvars import ContextVar
from psycopg.types.json import Jsonb
from . import db
from .adapters import UpstreamError,Deferred

active=ContextVar('native_mirror_operation',default=False)
urgent=ContextVar('playback_pressure_copy',default=False)
record_lock=threading.RLock()
prepare_pool=ThreadPoolExecutor(max_workers=2,thread_name_prefix='mirror-prepare')

def reserve_priority(task,accounts):
    ids=[]
    with db.tx() as c:
        for account in sorted(set(accounts),key=str):
            if account is None:continue
            lease=uuid.uuid5(task['id'],str(account));ids.append(lease)
            c.execute("INSERT INTO account_leases(id,connector_id,scope,expires_at) VALUES(%s,%s,'mirror-priority',now()+interval '2 minutes') ON CONFLICT(id) DO UPDATE SET expires_at=excluded.expires_at WHERE account_leases.connector_id=excluded.connector_id AND account_leases.scope='mirror-priority'",(lease,account))
    return ids

def release_priority(ids):
    if ids:
        with db.tx() as c:c.execute("DELETE FROM account_leases WHERE id=ANY(%s) AND scope='mirror-priority'",(ids,))

@contextmanager
def phase(task,name):
    ctx=task.setdefault('context',{});timings=ctx.setdefault('timings',{})
    item=timings.setdefault(name,{'seconds':0,'calls':0,'wait_seconds':0})
    item['first_at']=item.get('first_at',time.time());started=time.monotonic()
    try:yield
    except Exception as e:
        if isinstance(e,Deferred):
            item['wait_seconds']+=max(0,e.retry_after)
            item['last_wait']={'reason':e.safe_message,'seconds':e.retry_after,'at':time.time()}
        raise
    finally:
        with record_lock:
            item['seconds']=round(item['seconds']+time.monotonic()-started,3);item['calls']+=1;item['last_at']=time.time()
            with db.tx() as c:c.execute("UPDATE replica_tasks SET context=jsonb_set(context,'{timings}',%s::jsonb) WHERE id=%s",(Jsonb(timings),task['id']))

def timed(task,name,fn,*args,**kwargs):
    with phase(task,name):return fn(*args,**kwargs)

def copy_proof(task,source,target,remote):
    proof=task['context'].get('native_copy_proof',{})
    signature=[str(task['id']),str(target['id']),remote,source['size'],source['provider_hash'],task['context'].get('target_cid')]
    return proof if proof.get('signature')==signature and 0<=time.time()-proof.get('at',0)<30 and str(proof.get('fid','')).isdigit() else None

def save_copy_proof(task,source,target,remote,fid):
    return {'signature':[str(task['id']),str(target['id']),remote,source['size'],source['provider_hash'],task['context'].get('target_cid')],
            'fid':str(fid),'at':time.time()}

def prepare(task,source,target,api):
    from . import cloud_mirrors
    ctx=task['context'];parent=str(api.addition.get('root_folder_id') or '0')
    key='mirror-root:'+str(target['id'])+':'+parent
    cached=db.setting(key,{})
    root=cached.get('cid') if cached.get('mount')==target['config']['root'] else None
    if not root:
        root=cloud_mirrors.directory(api,parent,'见微副本')
        db.save_setting(key,{'cid':root,'mount':target['config']['root']})
    name=str(task['id']);uuid.UUID(name)
    if ctx.get('directory_intent'):
        # A lost mkdir response is recovered by one scoped exact-name search,
        # never a blind second create or an unbounded scan of the mirror root.
        values=api.request('GET','/files/search',params={'aid':1,'cid':root,'search_value':name,'offset':0,'limit':20,'format':'json'}).get('data')
        if not isinstance(values,list):raise UpstreamError('副本目录恢复查询无效',permanent=True)
        matches=[v for v in values if not v.get('fid') and v.get('n')==name and str(v.get('cid','')).isdigit()]
        if len(matches)!=1:raise UpstreamError('副本目录创建回执未确认，请核对；未重复创建目录',permanent=True)
        return str(matches[0]['cid'])
    ctx['directory_intent']=True;cloud_mirrors.checkpoint(task,ctx)
    try:result=api.request('POST','/files/add',data={'pid':root,'cname':name})
    except Deferred:
        ctx.pop('directory_intent',None);cloud_mirrors.checkpoint(task,ctx);raise
    cid=str(result.get('cid') or (result.get('data') or {}).get('cid') or '')
    if not cid.isdigit():raise UpstreamError('副本目录创建缺少有效回执，请核对',permanent=True)
    # A confirmed freshly-created UUID directory cannot contain an old payload.
    # Recovered/uncertain mkdir paths intentionally never get this proof.
    ctx['fresh_directory_cid']=cid
    ctx['fresh_directory_at']=time.time()
    return cid


def playback_client(ctx):
    from .security import unseal
    value=unseal(ctx.get('playback_client',''))
    if not value or not 0<=time.time()-value.get('at',0)<90:return {}
    if not all(isinstance(value.get(k),str) and value[k] for k in ('ua','ip','viewer')):return {}
    return value


# Legacy explicitly urgent tasks without a client receipt retain compatibility.
# Real client tasks lose priority when that bounded receipt expires.
PRIORITY_SQL="(coalesce((context->>'playback_priority_at')::bigint,0)>extract(epoch FROM now())-90 OR (context->>'playback_client' IS NULL AND (context->>'purpose'='playback_pressure' OR context->>'playback_priority'='true')))"


def playback_urgent(ctx):
    pressure=ctx.get('purpose')=='playback_pressure' or bool(ctx.get('playback_priority'))
    if not pressure:return False
    if ctx.get('playback_client'):
        client=playback_client(ctx)
        return bool(client) and client.get('urgent',True)
    return True


def prime_link(c,rid,account,version,link,client):
    """Publish already-byte-verified URL only to its exact requester scope."""
    from .security import digest,seal
    from .link_flight import cache_seconds
    key=digest(str(rid)+'\0'+client['viewer']+'\0'+client['ua']+'\0'+client['ip']+'\0'+str(version)+'\0redirect')
    value={'url':str(link)};ttl=cache_seconds(value,int(account['config'].get('link_ttl',180)))
    if ttl<=0:return
    c.execute("INSERT INTO link_cache VALUES(%s,%s,%s,now()+%s*interval '1 second',%s) ON CONFLICT(cache_key) DO UPDATE SET ciphertext=excluded.ciphertext,expires_at=excluded.expires_at,mapping_version=excluded.mapping_version",(key,account['id'],seal(value),ttl,version))
