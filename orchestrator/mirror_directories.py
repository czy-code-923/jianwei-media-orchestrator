"""A small pool of empty, owned directories, not a pool of video copies."""
import time,uuid
from psycopg.types.json import Jsonb
from . import db
from .adapters import Deferred,UpstreamError
from .security import seal,unseal


def key(account):return 'mirror-empty-directories:'+str(account['id'])

def target_count(account):
    cfg=account['config'];value=int(cfg.get('mirror_empty_directories',0))
    return max(2,min(24,value)) if value else min(12,max(4,int(cfg.get('play_max_concurrent',2))+2))


def take(c,account,task_id):
    row=c.execute('SELECT value FROM settings WHERE key=%s FOR UPDATE',(key(account),)).fetchone()
    value=unseal(row['value']) if row else {};items=value.get('items',[])
    valid=[x for x in items if x.get('mount')==account['config']['root'] and str(x.get('cid','')).isdigit() and time.time()-x.get('at',0)<86400]
    if not valid:return {}
    # Prefer the newest empty proof: a just-refilled folder can avoid a
    # redundant pre-receive read. Older pool entries still get revalidated.
    item=max(valid,key=lambda x:x['at']);uuid.UUID(item['name'])
    c.execute('UPDATE settings SET value=%s,updated_at=now() WHERE key=%s',(Jsonb(seal({'items':[x for x in items if x['name']!=item['name']]})),key(account)))
    return {'target_cid':item['cid'],'directory_name':item['name'],'directory_pool_reserved':str(task_id),'fresh_directory_cid':item['cid'],'fresh_directory_at':item['at']}


def snapshot():
    result=[]
    for a in db.connectors('openlist'):
        if a['config'].get('driver')!='115 Cloud' or a['config'].get('receive_mirror') is False:continue
        valid=[x for x in unseal(db.setting(key(a),'')).get('items',[]) if x.get('mount')==a['config']['root'] and str(x.get('cid','')).isdigit() and 0<=time.time()-x.get('at',0)<86400]
        target=target_count(a);count=len({x['name'] for x in valid})
        result.append({'id':str(a['id']),'ready':min(count,target),'target':target,'surplus':max(0,count-target)})
    return result


def folder(task,account):
    name=task['context'].get('directory_name') or str(task['id']);uuid.UUID(name)
    return account['config']['root'].rstrip('/')+'/见微副本/'+name


def one():
    from . import replicas,cloud_mirrors
    from .feeds import Share115
    cfg=replicas.policy()
    if not cfg.get('dynamic_enabled'):return False
    from .mirror_runtime import PRIORITY_SQL
    with db.tx() as c:
        if c.execute("SELECT 1 FROM replica_tasks WHERE state NOT IN ('completed','failed','expired') AND "+PRIORITY_SQL+" LIMIT 1").fetchone():return False
        if c.execute("SELECT 1 FROM mirror_demands WHERE expires_at>now() AND next_run<=now() AND reason='playback_overflow' LIMIT 1").fetchone():return False
    accounts=db.connectors('openlist')
    # Refill the most depleted pool first; a busy source account must not
    # starve a receiving account's empty-directory preparation.
    accounts.sort(key=lambda a:len(unseal(db.setting(key(a),'')).get('items',[]))/target_count(a))
    for account in accounts:
        a=account['config']
        if a.get('driver')!='115 Cloud' or a.get('receive_mirror') is False or a.get('playback_enabled') is False or not a.get('redirect_compatible'):continue
        if account.get('circuit_until') and account['circuit_until'].timestamp()>time.time():continue
        state=unseal(db.setting(key(account),''));items=[x for x in state.get('items',[]) if x.get('mount')==a['root'] and time.time()-x.get('at',0)<86400]
        target=target_count(account)
        if len(items)>=target:continue
        gate='mirror-directory-refill:'+str(account['id'])
        with db.tx() as c:
            won=c.execute("INSERT INTO operation_leases VALUES(%s,'directory-pool',now()+interval '2 minutes') ON CONFLICT(key) DO UPDATE SET expires_at=excluded.expires_at WHERE operation_leases.expires_at<now() RETURNING key",(gate,)).fetchone()
        if not won:continue
        try:
            api=Share115(account);parent=str(api.addition.get('root_folder_id') or '0')
            root_key='mirror-root:'+str(account['id'])+':'+parent;root=db.setting(root_key,{})
            cid=root.get('cid') if root.get('mount')==a['root'] else None
            if not cid:
                cid=cloud_mirrors.directory(api,parent,'见微副本');db.save_setting(root_key,{'cid':cid,'mount':a['root']})
            name=str(uuid.uuid4())
            # A lost POST response is never blindly replayed. This new empty
            # UUID is published only after a positive mkdir receipt.
            result=api.request('POST','/files/add',data={'pid':cid,'cname':name})
            made=str(result.get('cid') or (result.get('data') or {}).get('cid') or '')
            if not made.isdigit():raise UpstreamError('空目录预备缺少有效回执，未加入分流池')
            with db.tx() as c:
                c.execute('SELECT pg_advisory_xact_lock(67922192)')
                current=c.execute('SELECT value FROM settings WHERE key=%s FOR UPDATE',(key(account),)).fetchone()
                saved=unseal(current['value']) if current else {};live=saved.get('items',[])
                c.execute('INSERT INTO settings(key,value) VALUES(%s,%s) ON CONFLICT(key) DO UPDATE SET value=excluded.value,updated_at=now()',
                          (key(account),Jsonb(seal({'items':live+[{'name':name,'cid':made,'mount':a['root'],'at':time.time()}]}))))
            return True
        except Deferred:continue
        except UpstreamError as e:
            db.audit('mirror_directory_wait',e.safe_message,account['id']);return False
        finally:
            with db.tx() as c:c.execute('DELETE FROM operation_leases WHERE key=%s',(gate,))
    return False
