"""分类库与入库路径：不移动既有媒体，不改变旧库授权。"""
from pathlib import Path
from fastapi import Depends,HTTPException
from . import config,db
from .adapters import adapter

CATALOG=[
 ('chinese_movies','华语电影','movies'),('western_movies','欧美电影','movies'),('asian_movies','日韩电影','movies'),('other_movies','其他电影','movies'),
 ('chinese_tv','国产剧','tvshows'),('korean_tv','韩剧','tvshows'),('western_tv','欧美剧','tvshows'),('japanese_tv','日剧','tvshows'),('other_tv','其他剧集','tvshows'),
 ('chinese_animation','国漫','tvshows'),('japanese_animation','日番','tvshows'),('other_animation','其他动画','tvshows'),
 ('documentary_movies','纪录片·电影','movies'),('documentary_tv','纪录片·剧集','tvshows'),('variety','综艺','tvshows'),('music','音乐','music')]

def classify(identity,meta=None):
    meta=meta or {};chosen=identity.get('category','')
    if chosen in {x[0] for x in CATALOG}:return chosen
    music=identity.get('media_type')=='music'
    if music:return 'music'
    movie=identity.get('media_type')=='movie';genre={int(x.get('id',0)) for x in meta.get('genres',[])}
    countries=set(meta.get('origin_country') or [x.get('iso_3166_1') for x in meta.get('production_countries',[])])
    language=meta.get('original_language','')
    cn=bool(countries&{'CN','TW','HK'}) or language in ('zh','cn')
    jp='JP' in countries or language=='ja';kr='KR' in countries or language=='ko'
    if 99 in genre:return 'documentary_movies' if movie else 'documentary_tv'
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
              'SaveLocalMetadata':False,'PathInfos':[{'Path':item['emby_path']}],'EnableAutomaticSeriesGrouping':True}
        emby.api('POST','/Library/VirtualFolders',json={'Name':item['name'],'CollectionType':item['type'],'RefreshLibrary':False,'Paths':[item['emby_path']],'LibraryOptions':opts})
        made.append(item['name'])
    db.audit('libraries','分类媒体库已按独立目录建立，已有媒体文件未搬移',details={'created':made})
    return {'ok':True,'created':made}

def install(app,admin):
    @app.get('/api/libraries',dependencies=[Depends(admin)])
    def libraries():
        rows=db.connectors('emby');existing=adapter(rows[0]).api('GET','/Library/VirtualFolders').json() if rows else []
        return {'items':definitions(),'emby':[{'name':x['Name'],'id':x.get('ItemId'),'paths':x.get('Locations',[]),'type':x.get('CollectionType')} for x in existing]}
    @app.post('/api/libraries/provision',dependencies=[Depends(admin)])
    def create():return provision()
