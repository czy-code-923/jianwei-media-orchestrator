"""Persistent, bounded cloud recognition; uncertain filenames remain manual."""
import json,time,uuid
from pathlib import Path
from fastapi import Depends,HTTPException
from pydantic import BaseModel,Field
from psycopg.types.json import Jsonb
from . import db,media,workflow,naming,catalog,libraries
from .adapters import OpenList,Deferred,UpstreamError
from .security import digest,redacted_error

def mark(resource,state,reason,**details):
    result={'state':state,'reason':reason,**details}
    with db.tx() as c:
        c.execute('UPDATE resources SET labels=labels||%s WHERE id=%s AND path=%s AND size=%s AND identity=%s AND retired_at IS NULL',(Jsonb({'recognition':result}),resource['id'],resource['path'],resource['size'],Jsonb(resource['identity'])))
    return result

def identify(resource,options=None):
    options=options or {}
    from .library_routes import require_active
    require_active(resource)
    from . import title_identity
    if resource['labels'].get('content_changed'):return mark(resource,'manual','此路径的文件内容已替换，请先手动确认资料身份；未复用旧封面或映射')
    if resource['emby_item_id'] and resource['verified_at']:return {'state':'skipped','reason':'已入库，未重复匹配或刮削'}
    if title_identity.sample(resource['path']):return mark(resource,'skipped','样片或预告文件不作为正片自动入库')
    if resource['identity'].get('media_id') and not options.get('identity'):return {'state':'matched','identity':media.normalize_identity(resource['identity']),'reason':'沿用已确认资料'}
    if Path(resource['path']).suffix.lower() in media.AUDIO:
        from . import music
        identity=music.identify_local(resource);meta=media.metadata(identity,Path(resource['path']).stem)
        proposed=naming.standard_name(meta,identity,Path(resource['path']).name)
        with db.tx() as c:
            changed=c.execute("UPDATE resources SET identity=%s,asset_key=%s,labels=labels||%s WHERE id=%s AND identity=%s AND path=%s AND size=%s AND emby_item_id='' RETURNING id",(Jsonb(identity),media.asset_key(identity),Jsonb({'title':meta['_title'],'recognition':{'state':'matched','reason':'音乐文件采用独立本地资料身份；不冒充MusicBrainz专辑','proposed_name':proposed}}),resource['id'],Jsonb(resource['identity']),resource['path'],resource['size'])).fetchone()
        return {'state':'matched','identity':identity,'proposed_name':proposed,'reason':'音乐文件与专属目录已确认'} if changed else {'state':'skipped','reason':'资源已变化'}
    parsed=naming.parse(resource['path'])
    if parsed.get('manual_reason') and options.get('identity') and options['identity'].get('season'):
        parsed=naming.parse('/'+Path(resource['path']).name)
    if parsed.get('manual_reason'):return mark(resource,'manual',parsed['manual_reason'])
    identity={k:parsed[k] for k in ('source','media_id','media_type') if parsed.get(k) is not None}
    identity.setdefault('source','tmdb')
    if parsed['season'] is not None:identity['season']=parsed['season']
    # A legacy movie folder cannot override an explicit episode in the name.
    if parsed.get('category') and (parsed['media_type']=='movie' or parsed['category'] in {k for k,_,t in libraries.CATALOG if t=='tvshows'}):identity['category']=parsed['category']
    if parsed.get('year'):identity['year']=parsed['year']
    if options.get('identity'):
        identity.update(options['identity'])
        # Episode is always per-file, never stamp an entire batch as episode 1.
        identity.pop('episode',None)
    if not identity.get('media_id'):
        from . import metadata_policy
        matched,reason=metadata_policy.match(parsed,options['source']) if options.get('source') else metadata_policy.match(parsed)
        if not matched:return mark(resource,'manual',reason,parsed=parsed)
        identity.update(matched)
    try:meta=media.metadata(identity,parsed['title'])
    except UpstreamError as error:
        if error.status!=404 or identity.get('media_type')!='tv' or not identity.get('season'):raise
        identity.pop('season');meta=media.metadata(identity,parsed['title'])
    if not options.get('identity') and not parsed.get('media_id') and parsed.get('file_title') and parsed['file_title']!=parsed['title'] and not title_identity.compatible(parsed['file_title'],meta,identity):
        return mark(resource,'manual','文件夹与文件名片名不一致，需人工选择，不自动格式化',parsed=parsed)
    if identity['media_type']=='tv':
        if parsed.get('episode') is None:return mark(resource,'manual','已识别剧名，但单个文件缺少明确集数；请手动指定季集',parsed=parsed)
        if not identity.get('season'):
            seasons=[s for s in meta.get('_seasons',[]) if int(s.get('season_number',0))>0 and any(int(e.get('episode_number',0))==int(parsed['episode']) for e in s.get('episodes',[]))]
            if len(seasons)!=1:return mark(resource,'manual','资料有多个季，原命名未标明季数，需人工指定',parsed=parsed)
            identity['season']=int(seasons[0]['season_number'])
        identity['episode']=int(parsed['episode'])
        season=meta.get('_season') or next((s for s in meta.get('_seasons',[]) if int(s.get('season_number',0))==int(identity['season'])),{})
        if not any(int(e.get('episode_number',0))==identity['episode'] for e in season.get('episodes',[])):
            return mark(resource,'manual','资料源没有该季集，保留原名并等待人工核实',parsed=parsed)
    if not options.get('identity',{}).get('category') and any(meta.get(k) for k in ('genres','origin_country','production_countries','original_language')):
        identity['category']=libraries.classify({k:v for k,v in identity.items() if k!='category'},meta)
    from . import library_routes
    identity=library_routes.identity(resource,identity)
    proposed=naming.standard_name(meta,identity,Path(resource['path']).name)
    if not proposed:return mark(resource,'manual','无法生成明确季集的标准整理名，请手动指定')
    with db.tx() as c:
        changed=c.execute("UPDATE resources SET identity=%s,asset_key=%s,labels=(labels-'recognition_notice')||%s,updated_at=now() WHERE id=%s AND path=%s AND size=%s AND identity=%s AND retired_at IS NULL RETURNING id",
          (Jsonb(identity),media.asset_key(identity),Jsonb({'title':meta['_title'],'recognition':{'state':'matched','reason':'资料与季集已核实；标准名仅用于SSD整理和STRM','proposed_name':proposed}}),resource['id'],resource['path'],resource['size'],Jsonb(resource['identity']))).fetchone()
    if not changed:return {'state':'skipped','reason':'匹配过程中记录被手动修改，未覆盖新设置'}
    return {'state':'matched','identity':identity,'proposed_name':proposed,'reason':'影视身份与季集已确认'}

def equivalent(resource):
    if not resource.get('provider_hash'):return None
    with db.tx() as c:
        rows=c.execute("""SELECT r.* FROM resources r WHERE id<>%s AND provider_hash=%s AND size=%s AND asset_key=%s
          AND available AND retired_at IS NULL AND verified_at IS NOT NULL AND emby_item_id<>'' AND (expires_at IS NULL OR expires_at>now())
          AND NOT EXISTS(SELECT 1 FROM jobs j WHERE j.state NOT IN ('completed','cancelled')
            AND j.context->'files' @> jsonb_build_array(jsonb_build_object('id',r.id::text)))
          ORDER BY (labels ? 'owned_replica'),updated_at LIMIT 100""",(resource['id'],resource['provider_hash'],resource['size'],resource['asset_key'])).fetchall()
    rows=[r for r in rows if r['identity'].get('library_id')==resource['identity'].get('library_id')]
    return rows[0] if rows and len({(x['emby_item_id'],x['emby_source_id']) for x in rows})==1 else None

def alias_one():
    """Automatically attach a later copy only when its content proves equivalence."""
    with db.tx() as c:
        row=c.execute("""SELECT r.* FROM resources r WHERE r.available AND r.retired_at IS NULL
          AND r.emby_item_id='' AND r.provider_hash<>''
          AND coalesce((r.labels->>'alias_retry_at')::bigint,0)<extract(epoch FROM now())
          AND EXISTS (SELECT 1 FROM resources p WHERE p.id<>r.id AND p.provider_hash=r.provider_hash
            AND p.size=r.size AND p.available AND p.retired_at IS NULL AND p.verified_at IS NOT NULL
            AND p.emby_item_id<>'' AND (p.expires_at IS NULL OR p.expires_at>now()))
          ORDER BY r.updated_at LIMIT 1""").fetchone()
        if not row:return False
        c.execute('UPDATE resources SET labels=labels||%s WHERE id=%s',(Jsonb({'alias_retry_at':int(time.time())+3600}),row['id']))
        copies=c.execute("SELECT identity,asset_key,emby_item_id,emby_source_id FROM resources WHERE id<>%s AND provider_hash=%s AND size=%s AND available AND retired_at IS NULL AND verified_at IS NOT NULL AND emby_item_id<>'' AND (expires_at IS NULL OR expires_at>now())",(row['id'],row['provider_hash'],row['size'])).fetchall()
        from . import library_routes
        effective=library_routes.identity(row,row['identity'])
        copies=[x for x in copies if x['identity'].get('library_id')==effective.get('library_id')]
        identities={(x['asset_key'],x['emby_item_id'],x['emby_source_id']) for x in copies}
        if len(identities)!=1:return True
        canonical=copies[0]
        if row['identity'].get('media_id') and media.asset_key(row['identity'])!=canonical['asset_key']:return True
        changed=c.execute('UPDATE resources SET identity=%s,asset_key=%s WHERE id=%s AND path=%s AND size=%s AND provider_hash=%s AND identity=%s AND emby_item_id=\'\' RETURNING id',(Jsonb(canonical['identity']),canonical['asset_key'],row['id'],row['path'],row['size'],row['provider_hash'],Jsonb(row['identity']))).fetchone()
    if not changed:return True
    try:queue_resource(row['id'],merge_only=True)
    except Exception as error:
        with db.tx() as c:c.execute("UPDATE resources SET identity=%s,asset_key=%s WHERE id=%s AND emby_item_id='' AND identity=%s AND path=%s AND provider_hash=%s",(Jsonb(row['identity']),row['asset_key'],row['id'],Jsonb(canonical['identity']),row['path'],row['provider_hash']))
        db.audit('resource_alias_retry',redacted_error(error),row['id'])
    return True

def queue_resource(rid,merge_only=False):
    with db.tx() as c:resource=c.execute('SELECT * FROM resources WHERE id=%s AND available AND retired_at IS NULL',(rid,)).fetchone()
    if not resource:raise HTTPException(404,'资源不存在、不可用或已移除')
    from .library_routes import require_active
    require_active(resource)
    if resource['labels'].get('content_changed'):raise HTTPException(409,'文件内容已变化，请先手动重新确认资料身份')
    if resource['emby_item_id'] and resource['verified_at']:return {'ok':True,'skipped':True,'message':'资源已入库，未重复刮削或生成STRM'}
    if not resource['connector_id']:raise HTTPException(409,'本地文件请使用导入入口')
    if not resource['identity'].get('media_id'):raise HTTPException(409,'请先自动识别或手动指定资料')
    from . import library_routes
    identity=media.normalize_identity(library_routes.identity(resource,resource['identity']))
    if identity!=resource['identity']:
        with db.tx() as c:c.execute('UPDATE resources SET identity=%s WHERE id=%s',(Jsonb(identity),rid))
        resource['identity']=identity
    other=equivalent(resource)
    if other:
        from .reconcile import fingerprint
        account=next((x for x in db.connectors('openlist') if x['id']==resource['connector_id']),None)
        if not account:raise HTTPException(409,'网盘账号未启用')
        info=OpenList(account).stat(resource['path']);_,sha=fingerprint(info)
        if int(info.get('size',-1))!=resource['size'] or sha!=resource['provider_hash']:raise HTTPException(409,'文件大小或强散列变化，需重新扫描后核实')
        primary_account=next((a for a in db.connectors('openlist') if a['id']==other['connector_id']),None)
        if not primary_account:raise Deferred('等价主副本账号暂不可用，等待恢复后核验',retry_after=300)
        primary_info=OpenList(primary_account).stat(other['path']);_,primary_sha=fingerprint(primary_info)
        if int(primary_info.get('size',-1))!=other['size'] or primary_sha!=other['provider_hash']:raise HTTPException(409,'原等价副本已变化，未复用旧映射')
        labels={k:other['labels'][k] for k in ('library_path','metadata_path','category','resolution','codec','width','height','bitrate','runtime_ticks','primary_source') if k in other['labels']}
        labels.update(replica_of=str(other['id']),strm_anchor=other['labels'].get('strm_anchor') or str(other['id']))
        with db.tx() as c:
            c.execute('SELECT pg_advisory_xact_lock(hashtextextended(%s,41))',(str(rid),))
            c.execute('SELECT id FROM resources WHERE id=ANY(%s) ORDER BY id FOR UPDATE',([rid,other['id']],))
            fresh=c.execute('SELECT * FROM resources WHERE id=%s',(rid,)).fetchone()
            primary=c.execute('SELECT * FROM resources WHERE id=%s AND available AND retired_at IS NULL',(other['id'],)).fetchone()
            if not fresh or not primary or any(fresh[k]!=resource[k] for k in ('path','size','provider_hash','identity')) or any(primary[k]!=other[k] for k in ('provider_hash','emby_item_id','emby_source_id')):raise HTTPException(409,'资源映射已变化，未归并')
            c.execute('UPDATE resources SET emby_item_id=%s,emby_source_id=%s,verified_at=now(),labels=labels||%s,mapping_version=mapping_version+1 WHERE id=%s',(other['emby_item_id'],other['emby_source_id'],Jsonb(labels),rid))
            c.execute('DELETE FROM link_cache WHERE connector_id=%s',(resource['connector_id'],))
            db.audit('resource_equivalent','按相同资料身份、强散列及容量归并多盘等价副本；复用原生媒体与STRM',rid,conn=c)
        return {'ok':True,'merged':True,'message':'等价副本已加入调度；复用现有STRM和观看记录'}
    if merge_only:raise HTTPException(409,'等价源已变化，等待下一次低频核对，不创建下载任务')
    title=resource['labels'].get('title') or Path(resource['path']).stem
    meta=media.metadata(identity,title)
    entry=workflow.resource_entry(resource)
    entry['name']=naming.standard_name(meta,identity,entry['name']) or media.entry_name(entry['name'],identity,title)
    with db.tx() as c:
        job=workflow.create_job(title,identity,{'mode':'cloud_direct','organize_cloud':False,'upgrade':bool(resource['labels'].get('library_detached'))},resource_id=rid,conn=c)
        fresh=c.execute('SELECT * FROM jobs WHERE id=%s FOR UPDATE',(job['id'],)).fetchone()
        if fresh['state'] not in ('searching','blocked','failed') or fresh.get('lease_until') and fresh['lease_until'].timestamp()>time.time():return {'ok':True,'id':str(job['id']),'skipped':True,'message':'该资源已有入库任务，未重复提交'}
        c.execute("UPDATE jobs SET state='verifying',context=%s,attempt=0,last_error='',cancel_requested=false,next_run=now() WHERE id=%s",(Jsonb({'files':[entry],'manual_attached':True,'manual_run':True}),job['id']))
        from .security import unseal
        for feed in c.execute("SELECT id,secret FROM feed_entries WHERE state IN ('transferred','review') LIMIT 1000").fetchall():
            saved=unseal(feed['secret'])
            if saved.get('remote_path')==resource['path'] and saved.get('account')==str(resource['connector_id']):c.execute("UPDATE feed_entries SET job_id=%s,state='importing',identity=%s WHERE id=%s",(job['id'],Jsonb(identity),feed['id']))
    return {'ok':True,'id':str(job['id']),'message':'已提交校验、刮削与增量入库'}

class AutoOrganize(BaseModel):
    ids:list[uuid.UUID]=Field(default_factory=list,max_length=100)
    all_pending:bool=False
    organize:bool=True
    category:str=Field(default='',max_length=50)
    q:str=Field(default='',max_length=200)
    source:str=Field(default='',max_length=30)
    identity:dict=Field(default_factory=dict)

def submit(body,automatic=False):
    from . import providers
    if body.source and body.source not in providers.CATALOG:raise HTTPException(400,'不支持的资料源')
    if body.identity:
        if not media.valid_identity(body.identity) or body.identity.get('media_type') not in ('tv','movie'):raise HTTPException(400,'批量绑定需有效TMDB/TVDB作品身份')
        if any(k not in ('source','media_id','media_type','season','category','metadata_links') for k in body.identity):raise HTTPException(400,'批量仅绑定作品与季数；每个文件的集数独立识别')
    options={'source':body.source,'identity':body.identity,'automatic':automatic}
    with db.tx() as c:
        rows=c.execute("SELECT id FROM resources WHERE retired_at IS NULL AND available AND emby_item_id='' AND (%s OR id=ANY(%s)) AND (%s='' OR coalesce(identity->>'category',labels->>'category')=%s) AND path ILIKE %s ORDER BY updated_at LIMIT 1000",(body.all_pending,body.ids,body.category,body.category,'%'+body.q+'%')).fetchall()
        ids=[str(x['id']) for x in rows]
        if not ids:return {'ok':True,'skipped':True,'message':'没有待识别或待入库资源'}
        key=digest(json.dumps([sorted(ids),body.organize,options],sort_keys=True))
        c.execute('SELECT pg_advisory_xact_lock(hashtextextended(%s,42))',(key,))
        existing=c.execute("SELECT id FROM resource_automation WHERE fingerprint=%s AND state IN ('queued','running')",(key,)).fetchone()
        if existing:return {'ok':True,'id':str(existing['id']),'skipped':True,'message':'相同资源批次已排队'}
        bid=uuid.uuid4();c.execute('INSERT INTO resource_automation(id,fingerprint,ids,organize,options) VALUES(%s,%s,%s,%s,%s)',(bid,key,Jsonb(ids),body.organize,Jsonb(options)))
    return {'ok':True,'id':str(bid),'count':len(ids),'message':'已排队自动识别；不确定条目保留手动确认'}

def install(app,admin):
    @app.get('/api/resources/item/{rid}',dependencies=[Depends(admin)])
    def item(rid:uuid.UUID):
        with db.tx() as c:row=c.execute('SELECT * FROM resources WHERE id=%s AND retired_at IS NULL',(rid,)).fetchone()
        if not row:raise HTTPException(404,'资源不存在或已移除')
        return row
    @app.post('/api/resources/auto-organize',dependencies=[Depends(admin)])
    def create(body:AutoOrganize):return submit(body)
    @app.get('/api/resources/automation',dependencies=[Depends(admin)])
    def batches():
        with db.tx() as c:return {'items':c.execute("SELECT id,state,cursor,jsonb_array_length(ids) AS total,jsonb_array_length(results) AS result_total,(SELECT coalesce(jsonb_agg(value),'[]'::jsonb) FROM (SELECT value FROM jsonb_array_elements(results) WITH ORDINALITY ORDER BY ordinality DESC LIMIT 50) latest) AS results,last_error,updated_at FROM resource_automation ORDER BY created_at DESC LIMIT 8").fetchall()}
    @app.get('/api/resources/automation/{bid}',dependencies=[Depends(admin)])
    def batch_results(bid:uuid.UUID,page:int=1,q:str='',state:str=''):
        page=max(1,min(page,10000));pattern='%'+q[:200]+'%'
        with db.tx() as c:
            row=c.execute('SELECT id,state,cursor,jsonb_array_length(ids) AS total FROM resource_automation WHERE id=%s',(bid,)).fetchone()
            if not row:raise HTTPException(404,'识别批次不存在')
            where="id=%s AND (%s='' OR value->>'state'=%s) AND coalesce(value->>'path','') ILIKE %s"
            args=(bid,state,state,pattern)
            rows=c.execute('SELECT value FROM resource_automation CROSS JOIN LATERAL jsonb_array_elements(results) WITH ORDINALITY WHERE '+where+' ORDER BY ordinality LIMIT 30 OFFSET %s',args+((page-1)*30,)).fetchall()
            total=c.execute('SELECT count(*) AS n FROM resource_automation CROSS JOIN LATERAL jsonb_array_elements(results) WHERE '+where,args).fetchone()['n']
        return row|{'items':[x['value'] for x in rows],'result_total':total,'page':page,'page_size':30}

def one(manual_only=False):
    import threading
    with db.tx() as c:
        batch=c.execute("SELECT * FROM resource_automation WHERE state IN ('queued','running') AND next_run<=now() AND (NOT %s OR coalesce(options->>'automatic','false')<>'true') AND (lease_until IS NULL OR lease_until<now()) ORDER BY created_at FOR UPDATE SKIP LOCKED LIMIT 1",(manual_only,)).fetchone()
        if not batch:return False
        c.execute("UPDATE resource_automation SET state='running',lease_until=now()+interval '5 minutes' WHERE id=%s",(batch['id'],))
    rid=uuid.UUID(batch['ids'][batch['cursor']])
    stop=threading.Event()
    def heartbeat():
        while not stop.wait(30):
            try:
                with db.tx() as c:c.execute("UPDATE resource_automation SET lease_until=now()+interval '5 minutes' WHERE id=%s AND cursor=%s AND state='running'",(batch['id'],batch['cursor']))
            except Exception:pass
    keeper=threading.Thread(target=heartbeat,daemon=True);keeper.start();resource=None
    try:
        with db.tx() as c:resource=c.execute('SELECT * FROM resources WHERE id=%s AND available AND retired_at IS NULL',(rid,)).fetchone()
        if not resource:result={'state':'skipped','reason':'资源已移除'}
        else:
            options=batch.get('options') or {}
            result=identify(resource,options) if options.get('source') or options.get('identity') else identify(resource)
            if result['state']=='matched' and batch['organize']:
                queued=queue_resource(rid);result.update(state='merged' if queued.get('merged') else 'skipped' if queued.get('skipped') else 'queued',reason=queued['message'],job_id=queued.get('id'))
                if options.get('automatic') and queued.get('id') and not queued.get('skipped'):
                    with db.tx() as c:c.execute("UPDATE jobs SET context=(context-'manual_run')||%s WHERE id=%s",(Jsonb({'automatic_origin':True}),queued['id']))
        if result['state']=='manual':
            from . import title_identity
            title_identity.notice(resource,result['reason'])
        result.update(id=str(rid),path=resource['path'] if resource else '')
        if resource:
            with db.tx() as c:c.execute("UPDATE resources SET labels=labels||jsonb_build_object('automation_snapshot',jsonb_build_array(path,size,provider_hash,identity,8)) WHERE id=%s AND path=%s AND size=%s AND provider_hash=%s",(rid,resource['path'],resource['size'],resource['provider_hash']))
        with db.tx() as c:
            next_cursor=batch['cursor']+1
            c.execute("UPDATE resource_automation SET cursor=%s,results=results||%s,state=%s,lease_until=NULL,attempts=0,last_error='',updated_at=now() WHERE id=%s AND cursor=%s",(next_cursor,Jsonb([result]),'completed' if next_cursor==len(batch['ids']) else 'running',batch['id'],batch['cursor']))
    except Deferred as error:
        with db.tx() as c:c.execute("UPDATE resource_automation SET lease_until=NULL,next_run=now()+%s*interval '1 second',last_error=%s,updated_at=now() WHERE id=%s",(min(3600,max(5,error.retry_after)),redacted_error(error),batch['id']))
    except Exception as error:
        if isinstance(error,UpstreamError) and not error.permanent:
            # One unavailable metadata source must not hold all later files at
            # the head of a batch. Retry this resource in a later bounded pass.
            delay=min(21600,max(1800,error.retry_after))
            result={'id':str(rid),'path':resource['path'] if resource else '', 'state':'waiting','reason':redacted_error(error)+'；此项延后重试，其他资源继续处理'}
            with db.tx() as c:
                if resource:c.execute('UPDATE resources SET labels=labels||%s WHERE id=%s',(Jsonb({'automation_retry_at':int(time.time())+delay,'recognition':{'state':'waiting','reason':result['reason']}}),rid))
                c.execute("UPDATE resource_automation SET cursor=cursor+1,results=results||%s,state=%s,lease_until=NULL,attempts=0,last_error='',updated_at=now() WHERE id=%s AND cursor=%s",(Jsonb([result]),'completed' if batch['cursor']+1==len(batch['ids']) else 'running',batch['id'],batch['cursor']))
                db.audit('recognition_wait',result['reason'],rid,conn=c)
            return True
        result={'id':str(rid),'state':'failed','reason':str(error.detail)[:200] if isinstance(error,HTTPException) else redacted_error(error)}
        if resource:
            with db.tx() as c:c.execute('UPDATE resources SET labels=labels||%s WHERE id=%s AND path=%s AND size=%s',(Jsonb({'automation_retry_at':int(time.time())+21600}),rid,resource['path'],resource['size']))
        with db.tx() as c:c.execute('UPDATE resource_automation SET cursor=cursor+1,results=results||%s,state=%s,lease_until=NULL,attempts=0,last_error=%s,updated_at=now() WHERE id=%s AND cursor=%s',(Jsonb([result]),'completed' if batch['cursor']+1==len(batch['ids']) else 'running',result['reason'],batch['id'],batch['cursor']))
        db.audit('recognition_error',result['reason'],rid)
    finally:stop.set();keeper.join(timeout=1)
    return True
