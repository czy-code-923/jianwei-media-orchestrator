"""分类库与入库路径：不移动既有媒体，不改变旧库授权。"""
from pathlib import Path
from fastapi import Depends,HTTPException
from pydantic import BaseModel,Field
from . import config,db
from .adapters import adapter

CATALOG=[
 ('chinese_movies','华语电影','movies'),('chinese_tv','国产剧','tvshows'),('chinese_animation','国漫','tvshows'),
 ('western_movies','欧美电影','movies'),('western_tv','欧美剧','tvshows'),('korean_tv','韩剧','tvshows'),
 ('asian_movies','日韩电影','movies'),('japanese_tv','日剧','tvshows'),('japanese_animation','日番','tvshows'),
 ('other_movies','其他电影','movies'),('other_tv','其他剧集','tvshows'),('other_animation','其他动画','tvshows'),
 ('documentary','纪录片',''),('variety','综艺','tvshows'),('concerts','演唱会','movies'),('music','音乐','music')]

def concert(meta):
    import re
    title=' '.join(str(meta.get(k) or '') for k in ('_title','title','original_title','name','original_name')).strip()
    if re.search(r'(幕后|幕後|制作特辑|製作特輯|behind the scenes|making of)',title,re.I):return False
    if re.search(r'(演唱[会會]|音[乐樂][会會]|世界巡[回迴演]|巡[回迴]演出|巡演)',title):return True
    titles=[str(meta.get(k) or '').strip() for k in ('_title','title','original_title')]
    if any(re.search(r'\bconcert\b',v,re.I) and v.casefold() not in ('concert','the concert') for v in titles):return True
    if re.search(r'\b(live\s+(at|in)|the eras tour|world tour|concert film)\b',title,re.I):return True
    raw=meta.get('genres') or []
    if not isinstance(raw,(list,tuple,set)):raw=[raw]
    genres={int(v.get('id',0) if isinstance(v,dict) else v) for v in raw if str(v.get('id',0) if isinstance(v,dict) else v).isdigit()}
    return 10402 in genres and not genres.intersection({18,35}) and bool(re.search(r'(现场演唱|現場演唱|演唱会电影|concert film|live concert)',str(meta.get('overview') or ''),re.I))

class LibraryBinding(BaseModel):
    category:str=Field(max_length=100)
    library_id:str=Field(default='',max_length=128)

def classify(identity,meta=None):
    from .adapters import UpstreamError
    meta=meta or {};chosen=identity.get('category','');kind=identity.get('media_type')
    if kind=='series':kind='tv'
    if kind not in ('movie','tv','music'):raise UpstreamError('媒体类型尚未确认，请先匹配资料',permanent=True)
    if chosen in ('documentary_movies','documentary_tv'):chosen='documentary'
    types={k:t for k,_,t in CATALOG}
    if chosen and chosen not in types:raise UpstreamError('未知手动分类，请重新选择媒体库分类',permanent=True)
    if chosen in types:
        expected={'movie':'movies','tv':'tvshows','music':'music'}[kind]
        if types[chosen] and types[chosen]!=expected:raise UpstreamError('手动分类与电影/剧集/音乐类型不兼容，请调整分类',permanent=True)
        return chosen
    if kind=='music':return 'music'
    if kind=='movie' and concert(meta):return 'concerts'
    names=set();genre=set()
    raw=meta.get('genres') or []
    if not isinstance(raw,(list,tuple,set)):raw=[raw]
    for value in raw:
        if isinstance(value,dict):
            names.add(str(value.get('name','')).strip().casefold())
            try:genre.add(int(value.get('id',0)))
            except (TypeError,ValueError):pass
        elif isinstance(value,int) or isinstance(value,str) and value.isdigit():genre.add(int(value))
        elif isinstance(value,str):names.add(value.strip().casefold())
    origin=meta.get('origin_country') or meta.get('production_countries') or meta.get('country') or []
    if isinstance(origin,(str,dict)):origin=[origin]
    aliases={'CHINA':'CN','CHN':'CN','中国':'CN','中华人民共和国':'CN','中国大陆':'CN','JAPAN':'JP','日本':'JP','KOREA':'KR','SOUTH KOREA':'KR','韩国':'KR','UNITED STATES':'US','USA':'US','UNITED KINGDOM':'GB','UK':'GB','TAIWAN':'TW','HONG KONG':'HK','香港':'HK','台湾':'TW','MACAO':'MO','澳门':'MO'}
    aliases.update(dict(zip(('DEU','FRA','SWE','NOR','DNK','FIN','ITA','ESP','CAN','AUS','NZL','IRL','NLD','BEL','CHE','AUT','PRT','POL','CZE','GRC','RUS','GBR','JPN','KOR'),('DE','FR','SE','NO','DK','FI','IT','ES','CA','AU','NZ','IE','NL','BE','CH','AT','PT','PL','CZ','GR','RU','GB','JP','KR'))))
    countries=set()
    for value in origin:
        value=(value.get('iso_3166_1') or value.get('name') or '') if isinstance(value,dict) else str(value)
        value=value.strip().upper()
        if value:countries.add(aliases.get(value,value))
    language=str(meta.get('original_language') or '').replace('_','-').casefold().split('-')[0]
    cn=bool(countries&{'CN','TW','HK','MO'}) or language in ('zh','cn','cmn','yue')
    jp='JP' in countries or language=='ja';kr='KR' in countries or language=='ko'
    # TMDB numeric genres are canonicalized by our TVDB adapter too. Names
    # additionally cover manual and supplemental metadata without int crashes.
    if 99 in genre or names&{'documentary','纪录片','紀錄片','ドキュメンタリー','다큐멘터리'}:return 'documentary'
    if kind=='tv' and (16 in genre or names&{'animation','动画','動畫','アニメーション','애니메이션'}):return 'chinese_animation' if cn else 'japanese_animation' if jp else 'other_animation'
    if kind=='tv' and (genre&{10764,10767} or names&{'reality','talk','talk show','综艺','綜藝','真人秀'}):return 'variety'
    western=bool(countries&{'US','GB','FR','DE','CA','AU','IT','ES','NZ','IE','NL','BE','SE','NO','DK','FI','IS','CH','AT','PT','PL','CZ','GR','RU'}) or (not countries and language in ('en','fr','de','es','it','pt','ru'))
    if kind=='movie':return 'chinese_movies' if cn else 'asian_movies' if jp or kr else 'western_movies' if western else 'other_movies'
    return 'chinese_tv' if cn else 'japanese_tv' if jp else 'korean_tv' if kr else 'western_tv' if western else 'other_tv'


def record_catalog(raw):
    import time
    from .adapters import Deferred
    if not isinstance(raw,list) or any(not isinstance(x,dict) or not x.get('ItemId') or not x.get('Name') for x in raw):raise Deferred('媒体库目录尚未就绪，保留原绑定',retry_after=120)
    previous=db.setting('library_catalog_live',[])
    seen=float(db.setting('library_catalog_empty_seen',0) or 0)
    if not raw and previous and (not seen or time.time()-seen<900):
        if not seen:db.save_setting('library_catalog_empty_seen',time.time())
        db.save_setting('library_catalog_checked',int(time.time()))
        raise Deferred('空媒体库目录需低频二次复核，保留现有绑定',retry_after=900)
    live=[{'id':str(x['ItemId']),'name':x['Name'],'paths':x.get('Locations',[]),'type':x.get('CollectionType') or ''} for x in ordered(raw)]
    detach_removed_paths(previous,live)
    retired=db.setting('library_catalog_retired',{})
    for old in previous:
        if old['id'] not in {x['id'] for x in live}:retired[old['id']]=old|{'retired_at':int(time.time())}
    for row in live:retired.pop(row['id'],None)
    db.save_setting('library_catalog_retired',retired);db.save_setting('library_catalog_live',live)
    db.save_setting('library_catalog_empty_seen',0);db.save_setting('library_catalog_checked',int(time.time()))
    return live


def detach_removed_paths(previous,live):
    """Archive obsolete native mappings locally; never touch cloud/source files."""
    from psycopg.types.json import Jsonb
    def owned(rows):
        return [(r['id'],config.ROOT/'library'/Path(p).relative_to('/media/jianwei'))
                for r in rows for p in r.get('paths',[])
                if p.startswith('/media/jianwei/') and '..' not in Path(p).parts]
    current=owned(live)
    for lid,root in owned(previous):
        if any(root.is_relative_to(p) for _,p in current):continue
        # LIKE metacharacters are escaped because custom folders may contain _.
        prefix=str(root).replace('\\','\\\\').replace('%','\\%').replace('_','\\_')+'/%'
        with db.tx() as c:
            c.execute("""UPDATE resources SET labels=labels||jsonb_build_object(
              'library_detached',%s::text,'previous_emby_item_id',emby_item_id,'previous_emby_source_id',emby_source_id),
              emby_item_id='',emby_source_id='',mapping_version=mapping_version+1
              WHERE labels->>'library_path' LIKE %s AND emby_item_id<>''
              AND NOT EXISTS(SELECT 1 FROM unnest(%s::text[]) p WHERE starts_with(labels->>'library_path',p))""",
              (lid,prefix,[str(p)+'/' for _,p in current]))


def binding(identity,meta=None):
    from .adapters import Deferred
    from . import library_routes
    dedicated=library_routes.target(identity)
    if dedicated:return dedicated
    key=classify(identity,meta);catalog=db.setting('library_catalog_live',None)
    if catalog is None:return None  # Legacy/bootstrap installation, before first catalog sync.
    explicit=db.setting('library_bindings',{}).get(key)
    expected='/media/jianwei/catalog/'+key
    row=next((r for r in catalog if r['id']==explicit),None) if explicit else next((r for r in catalog if expected in r.get('paths',[])),None)
    if not row:raise Deferred('分类媒体库已移除或未绑定，请在媒体库分类重新绑定；资源文件保持',retry_after=900)
    if str(row['id']) in db.setting('paused_library_ids',[]):raise Deferred('目标媒体库已停用，保留资源且不进行自动入库',retry_after=3600)
    if key=='documentary' and row.get('type'):raise Deferred('纪录片需要影视混合媒体库，请调整绑定',retry_after=900)
    kind={'movie':'movies','tv':'tvshows','series':'tvshows','music':'music'}[identity['media_type']]
    if row.get('type') and row['type']!=kind:raise Deferred('目标媒体库类型与资源不兼容，请重新绑定；未整理资源',retry_after=900)
    return row


def refresh_for_import(emby):
    import time
    if db.setting('library_catalog_live',None) is not None and time.time()-db.setting('library_catalog_checked',0)>60:
        # Native catalog metadata only; no source probing or cloud scan.
        with db.tx() as c:
            if not c.execute("SELECT pg_try_advisory_xact_lock(67922172) AS ok").fetchone()['ok']:return
            record_catalog(emby.api('GET','/Library/VirtualFolders').json())

def location(identity,meta,folder):
    target=binding(identity,meta)
    # A known legacy folder stays stable so native IDs / UserData survive.
    legacy=config.ROOT/'library'/('movies' if identity['media_type']=='movie' else 'tv')/folder
    if legacy.is_dir() and (not target or any(legacy.is_relative_to(config.ROOT/'library'/Path(p).relative_to('/media/jianwei')) for p in target.get('paths',[]) if p.startswith('/media/jianwei/') and '..' not in Path(p).parts)):return legacy
    if target:
        path=next((p for p in target.get('paths',[]) if p.startswith('/media/jianwei/') and '..' not in Path(p).parts),None)
        if path is None:
            from .adapters import Deferred
            raise Deferred('绑定媒体库没有媒体管家SSD目录，请调整目录绑定',retry_after=900)
        return config.ROOT/'library'/Path(path).relative_to('/media/jianwei')/folder
    return config.ROOT/'library'/'catalog'/classify(identity,meta)/folder

def definitions():
    return [{'key':k,'name':n,'type':t,'local_path':str(config.ROOT/'library'/'catalog'/k),'emby_path':'/media/jianwei/catalog/'+k} for k,n,t in CATALOG]

def ordered(items):
    order={name:i for i,(_,name,_) in enumerate(CATALOG)}
    return sorted(items,key=lambda x:(order.get(x.get('Name',x.get('name')),len(order)),x.get('Name',x.get('name',''))))

def apply_order(emby):
    """Keep library IDs, names, paths and user exclusions; order presentation only."""
    native=emby.api('GET','/Library/VirtualFolders').json()
    ids=[str(x['ItemId']) for x in ordered(native)]
    for user in emby.api('GET','/Users').json():
        options=dict(user.get('Configuration') or {})
        previous=options.get('OrderedViews') or []
        options['OrderedViews']=ids+[x for x in previous if x not in ids]
        if options['OrderedViews']!=previous:
            emby.api('POST','/Users/'+user['Id']+'/Configuration',json=options)
    record_catalog(native)
    db.audit('library_order','已按国内到国外同步显示顺序；没有改名、移动文件或扩大库权限')
    return {'ok':True,'order':[x['Name'] for x in ordered(native)]}

def provision():
    rows=db.connectors('emby')
    if not rows:raise HTTPException(409,'请先连接 Emby')
    emby=adapter(rows[0]);existing=emby.api('GET','/Library/VirtualFolders').json();made=[]
    for item in definitions():
        Path(item['local_path']).mkdir(parents=True,exist_ok=True)
        if any(item['emby_path'] in x.get('Locations',[]) for x in existing):continue
        if any(x['Name']==item['name'] for x in existing):raise HTTPException(409,'同名媒体库已存在，请先手动绑定目录：'+item['name'])
        opts={'ContentType':item['type'],'PreferredMetadataLanguage':'zh','MetadataCountryCode':'CN',
              'EnableRealtimeMonitor':False,'EnableChapterImageExtraction':False,'ExtractChapterImagesDuringLibraryScan':False,
              'EnableMarkerDetection':False,'EnableMarkerDetectionDuringLibraryScan':False,'AutoGenerateChapters':False,'SaveLocalThumbnailSets':False,'ThumbnailImagesIntervalSeconds':-1,
              'SaveLocalMetadata':False,'PathInfos':[{'Path':item['emby_path']}],'EnableAutomaticSeriesGrouping':True}
        emby.api('POST','/Library/VirtualFolders',json={'Name':item['name'],'CollectionType':item['type'],'RefreshLibrary':False,'Paths':[item['emby_path']],'LibraryOptions':opts})
        made.append(item['name'])
    db.audit('libraries','分类媒体库已按独立目录建立，已有媒体文件未搬移',details={'created':made})
    record_catalog(emby.api('GET','/Library/VirtualFolders').json())
    return {'ok':True,'created':made}

def install(app,admin):
    @app.get('/api/libraries',dependencies=[Depends(admin)])
    def libraries():
        # Reading a settings page must not race bulk imports for Emby's API
        # slot. The worker refreshes this local catalog; sync only queues it.
        catalog=db.setting('library_catalog_live',None)
        if catalog is None:
            rows=db.connectors('emby');existing=adapter(rows[0]).api('GET','/Library/VirtualFolders').json() if rows else []
            if existing:record_catalog(existing)
        else:existing=[{'Name':x['name'],'ItemId':x['id'],'Locations':x['paths'],'CollectionType':x['type']} for x in catalog]
        bindings=db.setting('library_bindings',{})
        items=[]
        for item in definitions():
            selected=bindings.get(item['key'])
            linked=next((x for x in existing if str(x['ItemId'])==selected),None) if selected else next((x for x in existing if item['emby_path'] in x.get('Locations',[])),None)
            owned=next((p for p in (linked or {}).get('Locations',[]) if p.startswith('/media/jianwei/') and '..' not in Path(p).parts),None)
            actual=(linked or {}).get('CollectionType') or ''
            expected=item['type']
            compatible=bool(owned) and ((not expected and not actual) or (expected=='music' and actual=='music') or (expected and expected!='music' and actual in ('',expected)))
            if owned:item=item|{'emby_path':owned,'local_path':str(config.ROOT/'library'/Path(owned).relative_to('/media/jianwei'))}
            items.append(item|{'compatible':compatible,'library_id':str(linked['ItemId']) if linked else '', 'explicit_library_id':selected or '', 'library_name':linked['Name'] if linked else '', 'native_type':actual if linked else None})
        return {'items':items,'sync':db.setting('library_sync_status',{}),'retired':db.setting('library_catalog_retired',{}),'emby':[{'name':x['Name'],'id':str(x.get('ItemId')),'paths':x.get('Locations',[]),'type':x.get('CollectionType') or ''} for x in ordered(existing)]}
    @app.put('/api/libraries/bindings',dependencies=[Depends(admin)])
    def bind(body:LibraryBinding):
        expected=next((t for k,n,t in CATALOG if k==body.category),None)
        if expected is None:raise HTTPException(400,'请选择有效分类')
        rows=db.connectors('emby')
        if not rows:raise HTTPException(409,'请先连接Emby')
        from .adapters import Deferred
        try:live=record_catalog(adapter(rows[0]).api('GET','/Library/VirtualFolders').json())
        except Deferred as e:raise HTTPException(409,str(e)) from e
        if body.library_id:
            target=next((r for r in live if r['id']==body.library_id),None)
            if not target:raise HTTPException(409,'媒体库已移除，请刷新后选择')
            actual=target['type']
            if (not expected and actual) or (expected=='music' and actual!='music') or (expected and actual and actual!=expected):raise HTTPException(409,'分类与媒体库类型不兼容；纪录片应保留影视混合类型')
            if not any(p.startswith('/media/jianwei/') and '..' not in Path(p).parts for p in target['paths']):raise HTTPException(409,'请选择含媒体管家SSD目录的媒体库')
        saved=db.setting('library_bindings',{})
        if body.library_id:saved[body.category]=body.library_id
        else:saved.pop(body.category,None)
        db.save_setting('library_bindings',saved)
        db.audit('library_binding','已更新分类入库目标；现有媒体、路径和观看记录未改动',body.category,{'library_id':body.library_id})
        return {'ok':True,'message':'绑定已保存，仅后续整理使用；已入库资源保持原位置'}
    @app.post('/api/libraries/order',dependencies=[Depends(admin)])
    def order():
        rows=db.connectors('emby')
        if not rows:raise HTTPException(409,'请先连接 Emby')
        return apply_order(adapter(rows[0]))
    @app.post('/api/libraries/provision',dependencies=[Depends(admin)])
    def create():return provision()
    @app.post('/api/libraries/covers',dependencies=[Depends(admin)])
    def covers():
        from .library_art import apply
        rows=db.connectors('emby')
        if not rows:raise HTTPException(409,'请先连接 Emby')
        return apply(adapter(rows[0]))
    @app.post('/api/libraries/sync',dependencies=[Depends(admin)])
    def synchronize():
        import time
        db.save_setting('library_catalog_checked',0)
        db.save_setting('library_sync_status',{'state':'queued','requested_at':int(time.time()),'message':'已排队检查Emby分类目录；每次只核对一个网盘文件夹，播放优先'})
        return {'ok':True,'state':'queued','message':'已排队同步分类文件夹，后台自动继续；旧目录和资源保留'}


def cloud_directory(account,identity,meta,title):
    """Readable provider folders, independent from SSD artwork storage."""
    from .security import safe_name
    key=classify(identity,meta);target=binding(identity,meta);name=target['name'] if target else next(n for k,n,t in CATALOG if k==key)
    prefix=account['config']['root'].rstrip('/')+'/见微媒体库/'+safe_name(name)+'/'
    if identity.get('library_route_id'):
        from . import library_routes
        route=next((x for x in library_routes.rules() if x['id']==identity['library_route_id'] and x['account_id']==str(account['id']) and x.get('enabled',True)),None)
        if route:prefix=route['path'].rstrip('/')+'/'
    if identity.get('media_type')=='tv' and account.get('id'):
        import posixpath,re
        from collections import Counter
        from .security import cloud_path
        # Reuse a verified same-show folder, including custom year/ID names and
        # Season 1 spelling. No directory discovery calls or title-only guessing.
        with db.tx() as c:
            rows=c.execute("""SELECT path,identity FROM resources WHERE connector_id=%s AND available AND retired_at IS NULL
              AND verified_at IS NOT NULL AND emby_item_id<>'' AND identity->>'source'=%s AND identity->>'media_id'=%s
              AND identity->>'media_type' IN ('tv','series') ORDER BY last_seen_at DESC LIMIT 200""",(account['id'],identity.get('source','tmdb'),str(identity['media_id']))).fetchall()
        existing=[];bases=[]
        for row in rows:
            path=cloud_path(row['path'],account['config']['root']);parent=posixpath.dirname(path)
            if not parent.startswith(prefix):continue
            relative=parent[len(prefix):].split('/')
            if len(relative)==2 and re.fullmatch(r'Season\s*\d{1,3}',relative[1],re.I):
                bases.append(prefix+relative[0])
                if int(row['identity'].get('season') or 0)==int(identity.get('season') or 0):existing.append(parent)
        if existing:return Counter(existing).most_common(1)[0][0]
        if bases:
            path=Counter(bases).most_common(1)[0][0]
            return path+('/Season %02d'%int(identity['season']) if identity.get('season') else '')
    path=prefix+safe_name(title)
    if identity.get('media_type')=='tv' and identity.get('season'):path+='/Season %02d'%int(identity['season'])
    return path

def ensure_directory(cloud,path):
    from .security import cloud_path
    from .adapters import UpstreamError
    root=cloud.cfg['root'].rstrip('/') or '/';cloud_path(path,root)
    current=root.rstrip('/')
    for part in path[len(root):].strip('/').split('/'):
        current+='/'+part
        try:
            result=cloud.stat(current)
            if not result.get('is_dir'):raise UpstreamError('分类目录与已有文件重名，请修正',permanent=True)
        except UpstreamError as e:
            if e.status!=404:raise
            cloud.call('mkdir',{'path':current})

def place_resource(job,entry,meta):
    if not entry.get('connector_id'):return
    import uuid
    from pathlib import Path
    from psycopg.types.json import Jsonb
    from .adapters import OpenList,UpstreamError
    from .security import safe_name
    account=next(x for x in db.connectors('openlist') if str(x['id'])==entry['connector_id'])
    cloud=OpenList(account);directory=cloud_directory(account,job['identity'],meta,meta['_title'])
    old=entry['path'];target=directory+'/'+safe_name(Path(old).name)
    with db.tx() as c:record=c.execute('SELECT labels FROM resources WHERE id=%s',(entry['id'],)).fetchone()
    intent=(record or {}).get('labels',{}).get('relocation',{})
    if intent.get('old')==old:
        try:info=cloud.stat(intent['target'])
        except UpstreamError as e:
            if e.status!=404:raise
            info={}
        if int(info.get('size',-1))==entry['size']:
            target=intent['target']
            with db.tx() as c:
                c.execute("UPDATE resources SET path=%s,labels=labels-'relocation',mapping_version=mapping_version+1 WHERE id=%s",(target,entry['id']))
                c.execute('DELETE FROM link_cache WHERE connector_id=%s',(account['id'],))
            entry['path']=target;return
    if old==target:return
    ensure_directory(cloud,directory)
    try:existing=cloud.stat(target)
    except UpstreamError as e:
        if e.status!=404:raise
        existing=None
    if existing:
        target=directory+'/'+Path(old).stem+'.'+str(entry['id'])[:8]+Path(old).suffix
        try:
            collision=cloud.stat(target)
            if collision and int(collision.get('size',-1))!=entry['size']:raise UpstreamError('整理目标冲突，未覆盖已有文件',permanent=True)
            existing=collision
        except UpstreamError as e:
            if e.status!=404:raise
            existing=None
    if not existing:
        if Path(target).name!=Path(old).name:
            # Move then rename would expose a crash window. A temporary unique
            # directory keeps colliding user files untouched; retry can resume.
            directory+='/版本-'+str(entry['id'])[:8];ensure_directory(cloud,directory);target=directory+'/'+Path(old).name
        with db.tx() as c:c.execute('UPDATE resources SET labels=labels||%s WHERE id=%s',(Jsonb({'relocation':{'old':old,'target':target}}),entry['id']))
        cloud.call('move',{'src_dir':str(Path(old).parent).replace('\\','/'),'dst_dir':directory,'names':[Path(old).name]})
    info=cloud.stat(target)
    if int(info.get('size',-1))!=entry['size']:raise UpstreamError('分类移动尚未完成，保留旧映射等待核对')
    with db.tx() as c:
        duplicate=c.execute('SELECT id,emby_item_id FROM resources WHERE connector_id=%s AND path=%s AND id<>%s',(account['id'],target,entry['id'])).fetchone()
        if duplicate:
            if duplicate['emby_item_id']:raise UpstreamError('新路径已关联其他媒体，需人工核对',permanent=True)
            c.execute('DELETE FROM resources WHERE id=%s',(duplicate['id'],))
        c.execute("UPDATE resources SET path=%s,labels=(labels-'relocation')||%s,mapping_version=mapping_version+1 WHERE id=%s",(target,Jsonb({'previous_path':old}),entry['id']))
        c.execute('DELETE FROM link_cache WHERE connector_id=%s',(account['id'],))
    entry['path']=target


def _sync_one():
    """One bounded folder mutation per pass; never recursively delete media."""
    import time
    from .adapters import OpenList
    from .security import safe_name
    rows=db.connectors('emby')
    if not rows:return False
    if time.time()-db.setting('library_catalog_checked',0)>900:
        raw=adapter(rows[0]).api('GET','/Library/VirtualFolders').json()
        record_catalog(raw)
    # Creating a missing category directory never moves existing media. The
    # normal account gate gives playback priority; continuous imports must not
    # postpone this local catalog / bounded directory work forever.
    libraries=db.setting('library_catalog_live',[])
    for account in db.connectors('openlist'):
        if account['config'].get('read_only') or account['config'].get('driver') in ('QuarkTV','UCTV'):continue
        key='cloud_folders:'+str(account['id']);saved=db.setting(key,{})
        desired={x['id']:account['config']['root'].rstrip('/')+'/见微媒体库/'+safe_name(x['name']) for x in libraries}
        for lid,path in desired.items():
            if saved.get(lid)==path:continue
            cloud=OpenList(account);ensure_directory(cloud,path);saved[lid]=path
            db.save_setting(key,saved);return True
        for lid,path in list(saved.items()):
            if lid in desired:continue
            # Removing an Emby library removes a catalog entry, not its source
            # media. Never move/remove remote folders or rewrite resource paths.
            retired=db.setting('cloud_folders_retired:'+str(account['id']),{})
            retired[lid]=path;db.save_setting('cloud_folders_retired:'+str(account['id']),retired)
            saved.pop(lid);db.save_setting(key,saved)
            db.audit('library_cloud_sync','媒体库已移除；网盘目录、资源及映射保留，后续入库等待重新绑定',account['id'])
            return True
    return False


def sync_one():
    import time
    from .adapters import Deferred
    try:
        changed=_sync_one()
        state=db.setting('library_sync_status',{})
        if state.get('state') in ('queued','running','waiting'):
            # Active imports deliberately defer cloud mutations. Only call a
            # queued sync complete after all desired paths are recorded.
            catalog=db.setting('library_catalog_live',[])
            ready=db.setting('library_catalog_checked',0)>state.get('requested_at',0)
            for account in db.connectors('openlist'):
                if account['config'].get('read_only') or account['config'].get('driver') in ('QuarkTV','UCTV'):continue
                saved=db.setting('cloud_folders:'+str(account['id']),{})
                ready=ready and all(x['id'] in saved for x in catalog)
            db.save_setting('library_sync_status',state|{'state':'completed' if ready else 'running','updated_at':int(time.time()),'message':'分类文件夹同步完成；已有文件保留' if ready else '按账号预算逐目录同步，后台任务与播放优先'})
        return changed
    except Deferred as error:
        state=db.setting('library_sync_status',{})
        if state:db.save_setting('library_sync_status',state|{'state':'waiting','message':error.safe_message,'updated_at':int(time.time())})
        return False
