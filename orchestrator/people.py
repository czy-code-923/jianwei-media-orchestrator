"""Bounded SSD cast portraits exposed through standard native Emby people."""
import time,uuid,shutil
from psycopg.types.json import Jsonb
from . import db,config,artwork
from .security import digest,redacted_error
from .adapters import Emby,Deferred,UpstreamError

_usage_cache={}

def usage():
    path=config.ROOT/'metadata'/'_people'
    key=str(path);saved=_usage_cache.get(key,{})
    if time.monotonic()-saved.get('at',-120)<60:return saved['bytes']
    total=0
    for p in path.glob('*.jpg'):
        try:
            if p.is_file() and not p.is_symlink():total+=p.stat().st_size
        except FileNotFoundError:pass
    _usage_cache.clear();_usage_cache[key]={'at':time.monotonic(),'bytes':total}
    return total

def capacity():
    from .automation import settings
    disk=shutil.disk_usage(config.ROOT)
    reserve=float((config.DEFAULT_POLICY|db.setting('policy',{})).get('min_free_gb',50))*1024**3
    return {'people_owned_bytes':usage(),'people_reserved_bytes':usage()*4,'people_budget_mib':settings()['people_budget_mib'],
            'disk_total_bytes':disk.total,'disk_free_bytes':disk.free,'reserve_bytes':int(reserve),
            'note':'人物预算仅限演职员小图，已预留缓存与Emby原生副本余量，不是全部海报的容量上限。电影、剧集、季、单集图片存于本地SSD；人物按资料ID复用。低于磁盘安全水位时暂停新增人物图。'}

def allowed():
    from .automation import settings
    policy=settings()
    # Images are duplicated into the URL cache and native Emby store. Reserve
    # four times owned bytes rather than pretending only this directory exists.
    return policy['people_images'] and usage()*4+1024**2<=policy['people_budget_mib']*1024**2 and shutil.disk_usage(config.ROOT).free>float((config.DEFAULT_POLICY|db.setting('policy',{})).get('min_free_gb',50))*1024**3

def enqueue(item_id,meta):
    from .automation import settings
    if not settings()['people_images']:return
    cast=[{k:p.get(k) for k in ('id','name','character','profile_path')} for p in (meta.get('credits') or {}).get('cast',[])[:30] if p.get('id') and p.get('name') and artwork.tmdb_image(p.get('profile_path'))]
    if not cast:return
    import json
    key='people_queue:'+str(item_id);signature=digest(json.dumps(cast,sort_keys=True))
    with db.tx() as c:
        prior=c.execute('SELECT value FROM settings WHERE key=%s FOR UPDATE',(key,)).fetchone()
        if prior and prior['value'].get('signature')==signature:return
        value={'signature':signature,'revision':str(uuid.uuid4()),'item_id':str(item_id),'cast':cast,'cursor':0,'next_run':0,'state':'queued'}
        c.execute('INSERT INTO settings(key,value) VALUES(%s,%s) ON CONFLICT(key) DO UPDATE SET value=excluded.value,updated_at=now()', (key,Jsonb(value)))

def one():
    from .background_budget import busy
    if busy() or not allowed():return False
    with db.tx() as c:
        row=c.execute("SELECT key,value FROM settings WHERE key LIKE 'people_queue:%%' AND value->>'state'='queued' AND (value->>'next_run')::bigint<extract(epoch FROM now()) ORDER BY updated_at FOR UPDATE SKIP LOCKED LIMIT 1").fetchone()
        if not row:return False
        value=dict(row['value']);c.execute("UPDATE settings SET value=value||%s WHERE key=%s",(Jsonb({'next_run':int(time.time())+300}),row['key']))
    try:
        accounts=db.connectors('emby')
        if not accounts:raise Deferred('人物图片等待Emby连接',retry_after=300)
        emby=Emby(accounts[0]);items=emby.api('GET','/Items',params={'Ids':value['item_id'],'Fields':'People,ProviderIds,Overview,Genres,Studios,Tags,Taglines,SortName,OriginalTitle,DateCreated','Limit':1}).json().get('Items',[])
        if not items:raise Deferred('人物图片等待原生媒体识别',retry_after=300)
        item=items[0];people=item.get('People') or []
        if not people and not value.get('seeded') and not item.get('LockData'):
            item['People']=[{'Name':p['name'],'Role':p.get('character') or '', 'Type':'Actor','ProviderIds':{'Tmdb':str(p['id'])}} for p in value['cast']]
            emby.api('POST','/Items/'+value['item_id'],json=item);value['seeded']=True;value['next_run']=int(time.time())+30
        else:
            actor=value['cast'][value['cursor']];matches=[p for p in people if p.get('Name')==actor['name'] and p.get('Id')]
            if len(matches)==1:
                person=matches[0];pid=str(person['Id'])
                existing=emby.api('GET','/Items',params={'Ids':pid,'Fields':'ProviderIds','Limit':1}).json().get('Items',[])
                if existing and str((existing[0].get('ProviderIds') or {}).get('Tmdb',actor['id']))==str(actor['id']):
                    path=config.ROOT/'metadata'/'_people'/('tmdb-'+str(actor['id'])+'.jpg')
                    if not artwork.fetch(artwork.tmdb_image(actor['profile_path'],'w185'),path):raise Deferred('人物图片源暂不可用，沿用缓存并低频重试',retry_after=21600)
                    artwork.sync_item(emby,pid,{'Primary':path})
            else:raise UpstreamError('人物尚未唯一映射至Emby，未套用其他同名人物图片',retry_after=300)
            value['cursor']+=1;value['next_run']=int(time.time())+5
            if value['cursor']>=len(value['cast']):value['state']='completed'
        value.pop('error',None);value['attempts']=0
    except Exception as exc:
        value['error']=redacted_error(exc);value['next_run']=int(time.time())+max(60,getattr(exc,'retry_after',300))
        if not isinstance(exc,Deferred):
            value['attempts']=value.get('attempts',0)+1
            if value['attempts']>=5:value['state']='failed';db.audit('people_artwork_error',value['error'],value['item_id'])
    with db.tx() as c:c.execute("UPDATE settings SET value=%s,updated_at=now() WHERE key=%s AND value->>'revision'=%s",(Jsonb(value),row['key'],value['revision']))
    return True
