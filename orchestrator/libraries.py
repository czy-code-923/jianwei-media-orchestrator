"""分类库与入库路径：不移动既有媒体，不改变旧库授权。"""
from pathlib import Path
from fastapi import Depends,HTTPException
from . import config,db
from .adapters import adapter

CATALOG=[
 ('chinese_movies','华语电影','movies'),('chinese_tv','国产剧','tvshows'),('chinese_animation','国漫','tvshows'),
 ('western_movies','欧美电影','movies'),('western_tv','欧美剧','tvshows'),('korean_tv','韩剧','tvshows'),
 ('asian_movies','日韩电影','movies'),('japanese_tv','日剧','tvshows'),('japanese_animation','日番','tvshows'),
 ('other_movies','其他电影','movies'),('other_tv','其他剧集','tvshows'),('other_animation','其他动画','tvshows'),
 ('documentary','纪录片',''),('variety','综艺','tvshows'),('music','音乐','music')]

def classify(identity,meta=None):
    meta=meta or {};chosen=identity.get('category','')
    if chosen in ('documentary_movies','documentary_tv'):chosen='documentary'
    if chosen in {x[0] for x in CATALOG}:return chosen
    music=identity.get('media_type')=='music'
    if music:return 'music'
    movie=identity.get('media_type')=='movie';genre={int(x.get('id',0)) for x in meta.get('genres',[])}
    countries=set(meta.get('origin_country') or [x.get('iso_3166_1') for x in meta.get('production_countries',[])])
    language=meta.get('original_language','')
    cn=bool(countries&{'CN','TW','HK'}) or language in ('zh','cn')
    jp='JP' in countries or language=='ja';kr='KR' in countries or language=='ko'
    if 99 in genre:return 'documentary'
    if 16 in genre and not movie:return 'chinese_animation' if cn else 'japanese_animation' if jp else 'other_animation'
    if not movie and genre&{10764,10767}:return 'variety'
    if movie:return 'chinese_movies' if cn else 'asian_movies' if jp or kr else 'western_movies' if countries&{'US','GB','FR','DE','CA','AU','IT','ES'} else 'other_movies'
    return 'chinese_tv' if cn else 'japanese_tv' if jp else 'korean_tv' if kr else 'western_tv' if countries&{'US','GB','FR','DE','CA','AU'} else 'other_tv'

def location(identity,meta,folder):
    # A known legacy folder stays stable so native IDs / UserData survive.
    legacy=config.ROOT/'library'/('movies' if identity['media_type']=='movie' else 'tv')/folder
    if legacy.is_dir():return legacy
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
    db.save_setting('library_catalog_live',[{'id':x['ItemId'],'name':x['Name'],'paths':x.get('Locations',[])} for x in ordered(native)])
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
    return {'ok':True,'created':made}

def install(app,admin):
    @app.get('/api/libraries',dependencies=[Depends(admin)])
    def libraries():
        rows=db.connectors('emby');existing=adapter(rows[0]).api('GET','/Library/VirtualFolders').json() if rows else []
        return {'items':definitions(),'emby':[{'name':x['Name'],'id':x.get('ItemId'),'paths':x.get('Locations',[]),'type':x.get('CollectionType')} for x in ordered(existing)]}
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
        db.save_setting('library_catalog_checked',0)
        return {'ok':True,'message':'已排队检查Emby媒体库，并逐目录同步网盘；非空旧目录转入保留区'}


def cloud_directory(account,identity,meta,title):
    """Readable provider folders, independent from SSD artwork storage."""
    from .security import safe_name
    key=classify(identity,meta);name=next(n for k,n,t in CATALOG if k==key)
    path=account['config']['root'].rstrip('/')+'/见微媒体库/'+name+'/'+safe_name(title)
    if identity.get('media_type')=='tv' and identity.get('season'):path+='/Season %02d'%int(identity['season'])
    return path

def ensure_directory(cloud,path):
    from .security import cloud_path
    from .adapters import UpstreamError
    root=cloud.cfg['root'].rstrip('/');cloud_path(path,root)
    current=root
    for part in path[len(root):].strip('/').split('/'):
        current+='/'+part
        try:
            result=cloud.stat(current)
            if not result.get('is_dir'):raise UpstreamError('分类目录与已有文件重名，请修正',permanent=True)
        except UpstreamError as e:
            if e.permanent:raise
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
            if e.permanent:raise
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
        if e.permanent:raise
        existing=None
    if existing:
        target=directory+'/'+Path(old).stem+'.'+str(entry['id'])[:8]+Path(old).suffix
        try:
            collision=cloud.stat(target)
            if collision and int(collision.get('size',-1))!=entry['size']:raise UpstreamError('整理目标冲突，未覆盖已有文件',permanent=True)
            existing=collision
        except UpstreamError as e:
            if e.permanent:raise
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


def sync_one():
    """One bounded folder mutation per pass; never recursively delete media."""
    import time
    from .adapters import OpenList
    from .security import safe_name
    rows=db.connectors('emby')
    with db.tx() as c:
        if c.execute("SELECT 1 FROM jobs WHERE state IN ('uploading','verifying','importing') AND NOT cancel_requested LIMIT 1").fetchone():return False
    if not rows:return False
    if time.time()-db.setting('library_catalog_checked',0)>900:
        raw=adapter(rows[0]).api('GET','/Library/VirtualFolders').json()
        db.save_setting('library_catalog_live',[{'id':x['ItemId'],'name':x['Name'],'paths':x.get('Locations',[])} for x in ordered(raw)])
        db.save_setting('library_catalog_checked',int(time.time()))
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
            cloud=OpenList(account);listing=cloud.list(path)
            if int(listing.get('total',-1))==0:cloud.call('remove',{'dir':path.rsplit('/',1)[0],'names':[path.rsplit('/',1)[1]]})
            else:
                archive=account['config']['root'].rstrip('/')+'/已移除媒体库';ensure_directory(cloud,archive)
                cloud.call('move',{'src_dir':path.rsplit('/',1)[0],'dst_dir':archive,'names':[path.rsplit('/',1)[1]]})
                new=archive+'/'+path.rsplit('/',1)[1]
                with db.tx() as c:
                    c.execute("UPDATE resources SET path=%s||substring(path from %s),mapping_version=mapping_version+1 WHERE connector_id=%s AND left(path,length(%s)+1)=%s||'/'",(new,len(path)+1,account['id'],path,path))
                    c.execute('DELETE FROM link_cache WHERE connector_id=%s',(account['id'],))
            saved.pop(lid);db.save_setting(key,saved);db.audit('library_cloud_sync','已移除媒体库的网盘目录已同步；非空内容移入保留区',account['id']);return True
    return False
