"""Role-specific SSD artwork with bounded downloads and optional frame fallback."""
import base64,io,json,re,shutil,subprocess,sys,tempfile,time,uuid
from pathlib import Path
import httpx
from PIL import Image,ImageDraw,ImageFont,ImageOps,ImageStat
from . import config,db
from .security import digest,endpoint,local_path

Image.MAX_IMAGE_PIXELS=24000000
HOSTS={'image.tmdb.org','lain.bgm.tv','covers.openlibrary.org','static.tvmaze.com','artworks.thetvdb.com','assets.fanart.tv','coverartarchive.org','archive.org'}

def jpeg(raw):
    with Image.open(io.BytesIO(raw)) as image:
        if image.width*image.height>24000000:raise ValueError('image dimensions exceed budget')
        image.load();image=ImageOps.exif_transpose(image).convert('RGB');image.thumbnail((1920,1920))
        out=io.BytesIO();image.save(out,'JPEG',quality=87);return out.getvalue()

def fetch(url,path,replace=False):
    from .media import atomic_write
    if path.is_file() and not replace:
        try:
            with Image.open(path) as image:image.verify()
            return True
        except Exception:pass
    cache=local_path(config.ROOT/'metadata'/'_images'/(digest(url)+'.jpg'),[config.ROOT/'metadata'],exists=False)
    if cache.is_file():
        try:
            with Image.open(cache) as image:image.verify()
            atomic_write(path,cache.read_bytes());return True
        except Exception:pass
    failure=cache.with_suffix('.retry.json')
    if failure.is_file() and json.loads(failure.read_text()).get('after',0)>time.time():return False
    try:
        for hop in range(4):
            endpoint(url,hosts=HOSTS)
            with httpx.Client(timeout=25,trust_env=False,follow_redirects=False) as client:
                with client.stream('GET',url,headers={'User-Agent':'JianweiMedia/0.6 (self-hosted metadata)'}) as response:
                    if response.status_code in (301,302,307,308):
                        from urllib.parse import urljoin
                        url=urljoin(url,response.headers['location']);continue
                    response.raise_for_status();raw=bytearray()
                    for part in response.iter_bytes():
                        raw.extend(part)
                        if len(raw)>8*1024**2:raise ValueError('image exceeds budget')
                    content=jpeg(raw);atomic_write(cache,content);atomic_write(path,content);failure.unlink(missing_ok=True);return True
    except Exception as error:
        atomic_write(failure,json.dumps({'after':int(time.time())+21600,'error':type(error).__name__}).encode())
    return False

def tmdb_image(value,width='w1280'):
    return 'https://image.tmdb.org/t/p/'+width+value if isinstance(value,str) and re.fullmatch(r'/[A-Za-z0-9_-]+\.(jpg|png)',value) else ''

def landscape(source,target,title='',placeholder=False):
    from .media import atomic_write
    canvas=Image.new('RGB',(1280,720),'#e7edf7')
    portrait=False
    if source and Path(source).is_file():
        with Image.open(source) as image:
            image=ImageOps.exif_transpose(image).convert('RGB')
            portrait=image.height>image.width
            if image.width>=image.height:canvas=ImageOps.fit(image,(1280,720))
            else:
                image.thumbnail((450,620));canvas.paste(image,(80,(720-image.height)//2))
    if placeholder or portrait:
        draw=ImageDraw.Draw(canvas);font_path='/usr/share/fonts/opentype/noto/NotoSansCJK-Regular.ttc'
        font=ImageFont.truetype(font_path,40) if Path(font_path).is_file() else ImageFont.load_default(size=32)
        small=ImageFont.truetype(font_path,22) if Path(font_path).is_file() else ImageFont.load_default(size=18)
        draw.text((570 if source else 100,270),title[:18],fill='#394b67',font=font)
        draw.text((570 if source else 100,350),'见微 · 暂无横版资料图',fill='#687b97',font=small)
    out=io.BytesIO();canvas.save(out,'JPEG',quality=87);atomic_write(target,out.getvalue())

def first_frame(entry,target):
    from .background_budget import busy
    if busy():return False
    with db.tx() as conn:
        if not conn.execute('SELECT pg_try_advisory_xact_lock(67922123) AS ok').fetchone()['ok']:return False
        return _first_frame(entry,target)

def _mp4_tail(client,url,path,total):
    """Complete only a bounded MP4 index range; preserve original file offsets."""
    head=path.stat().st_size
    if total<=head or total>1024**4:return False
    start=max(head,total-1024**2);end=total-1
    for hop in range(4):
        endpoint(url)
        with client.stream('GET',url,headers={'User-Agent':'JianweiArtwork/0.6','Range':f'bytes={start}-{end}'}) as response:
            if response.status_code in (301,302,307,308):
                from urllib.parse import urljoin
                url=urljoin(url,response.headers['location']);continue
            expected=f'bytes {start}-{end}/{total}'
            if response.status_code!=206 or response.headers.get('Content-Range')!=expected:return False
            raw=bytearray();began=time.monotonic()
            for chunk in response.iter_bytes(65536):
                raw.extend(chunk)
                if len(raw)>end-start+1 or time.monotonic()-began>20:return False
            if len(raw)!=end-start+1:return False
            # Sparse holes take no SSD blocks. An invalid or ignored Range never
            # creates a huge file or writes a full upstream response to disk.
            with path.open('r+b') as output:
                output.truncate(total);output.seek(start);output.write(raw)
            return True
    return False

def _first_frame(entry,target):
    """Decode one frame from at most 24 MiB; no video encoding or remux output."""
    from .adapters import OpenList,account_slot
    from .media import atomic_write
    if not shutil.which('ffmpeg'):return False
    try:
        with tempfile.TemporaryDirectory(prefix='artwork-',dir=config.ROOT/'staging') as temp:
            if entry.get('connector_id'):
                row=next(x for x in db.connectors('openlist') if str(x['id'])==str(entry['connector_id']))
                url=OpenList(row).link(entry['path'],'JianweiArtwork/0.6');path=Path(temp)/'source.part'
                with account_slot(row),httpx.Client(timeout=20,trust_env=False,follow_redirects=False) as client:
                    for hop in range(4):
                        endpoint(url)
                        with client.stream('GET',url,headers={'User-Agent':'JianweiArtwork/0.6','Range':'bytes=0-20971519'}) as response:
                            if response.status_code in (301,302,307,308):
                                from urllib.parse import urljoin
                                url=urljoin(url,response.headers['location']);continue
                            response.raise_for_status();remaining=20*1024**2;started=time.monotonic()
                            with path.open('wb') as output:
                                for chunk in response.iter_bytes(65536):
                                    output.write(chunk[:remaining]);remaining-=min(remaining,len(chunk))
                                    if remaining<=0:break
                                    if time.monotonic()-started>20:break
                            break
                    else:return False
            else:path=local_path(entry['path'],[config.ROOT/'downloads',config.ROOT/'staging',config.ROOT/'library'])
            args=[sys.executable,'-m','orchestrator.frame','-nostdin','-v','error','-max_alloc','33554432','-threads','1','-filter_threads','1','-protocol_whitelist','file,pipe','-analyzeduration','5000000','-probesize','5000000','-i',str(path),'-frames:v','1','-an','-vf','scale=960:-2','-f','image2pipe','-vcodec','mjpeg','pipe:1']
            result=subprocess.run(args,capture_output=True,timeout=30)
            if result.returncode and entry.get('connector_id') and b'moov atom not found' in result.stderr:
                with account_slot(row),httpx.Client(timeout=20,trust_env=False,follow_redirects=False) as client:
                    complete=_mp4_tail(client,url,path,int(entry.get('size') or 0))
                if complete:result=subprocess.run(args,capture_output=True,timeout=30)
            if result.returncode or not result.stdout or len(result.stdout)>8*1024**2:return False
            raw=jpeg(result.stdout)
            with Image.open(io.BytesIO(raw)) as image:
                black=max(ImageStat.Stat(image).mean)<8
            if black:
                retry=args.copy();retry[retry.index('-i'):retry.index('-i')]=['-ss','1']
                result=subprocess.run(retry,capture_output=True,timeout=30)
                if result.returncode or not result.stdout or len(result.stdout)>8*1024**2:return False
                raw=jpeg(result.stdout)
                with Image.open(io.BytesIO(raw)) as image:
                    if max(ImageStat.Stat(image).mean)<8:return False
            atomic_write(target,raw);return True
    except Exception:return False

def prepare(meta,identity,entry=None):
    from .media import atomic_write,asset_key
    directory=config.ROOT/'metadata'/digest(asset_key(identity));directory.mkdir(parents=True,exist_ok=True)
    manifest=directory/'artwork.json';saved=json.loads(manifest.read_text()) if manifest.is_file() else {}
    roles={}
    for role,key in [('poster','poster_path'),('backdrop','backdrop_path')]:
        path=directory/(role+'.jpg');url=tmdb_image(meta.get(key)) or meta.get('_'+role+'_url','')
        if url and fetch(url,path,replace=saved.get(role,{}).get('url')!=url):roles[role]={'source':meta.get('_provider',identity.get('source','tmdb')),'url':url}
    poster=directory/'poster.jpg'
    if poster.is_file():
        with Image.open(poster) as image:
            if image.width>=image.height:
                image=ImageOps.pad(image.convert('RGB'),(720,1080),color='#e7edf7');out=io.BytesIO();image.save(out,'JPEG',quality=87);atomic_write(poster,out.getvalue())
                roles.setdefault('poster',saved.get('poster',{}))['aspect_adjusted']=True
    season=int(identity.get('season') or 0);episode=int(identity.get('episode') or 0)
    season_meta=meta.get('_season') or next((s for s in meta.get('_seasons',[]) if int(s.get('season_number',0))==season),{})
    season_path=directory/('season%02d-poster.jpg'%season)
    if season:
        url=tmdb_image(season_meta.get('poster_path'),'w780') or season_meta.get('_poster_url','')
        if url and fetch(url,season_path,replace=saved.get('season',{}).get('url')!=url):roles['season']={'source':meta.get('_provider',identity.get('source','tmdb')),'url':url}
        elif not season_path.exists() and (directory/'poster.jpg').exists():shutil.copyfile(directory/'poster.jpg',season_path);roles['season']={'source':'series_poster_fallback'}
    still=directory/('S%02dE%04d.jpg'%(season,episode))
    if episode:
        data=next((x for x in season_meta.get('episodes',[]) if int(x.get('episode_number',0))==episode),{})
        url=tmdb_image(data.get('still_path')) or data.get('_still_url','')
        if url and fetch(url,still,replace=saved.get('episode',{}).get('url')!=url):roles['episode']={'source':meta.get('_provider',identity.get('source','tmdb'))+'_episode','url':url}
        elif not still.exists() or (entry and saved.get('episode',{}).get('source') in ('placeholder','series_art_fallback') and time.time()-saved.get('episode',{}).get('frame_attempt_at',0)>86400):
            if entry and db.setting('artwork_policy',{}).get('frame_fallback',True) and first_frame(entry,still):roles['episode']={'source':'first_frame','budget_bytes':24*1024**2}
            else:
                source=directory/'backdrop.jpg' if (directory/'backdrop.jpg').exists() else directory/'poster.jpg'
                landscape(source if source.exists() else None,still,meta.get('_title','媒体'),placeholder=not source.exists());roles['episode']={'source':'series_art_fallback' if source.exists() else 'placeholder','frame_attempt_at':int(time.time()) if entry else 0}
    improved=roles.get('episode',{}).get('source') in ('first_frame','tmdb_episode')
    if not (directory/'backdrop.jpg').exists() or (improved and saved.get('backdrop',{}).get('source') in ('local_art_fallback','placeholder')):
        source=still if still.exists() else directory/'poster.jpg'
        landscape(source if source.exists() else None,directory/'backdrop.jpg',meta.get('_title','媒体'),placeholder=not source.exists());roles['backdrop']={'source':'local_art_fallback' if source.exists() else 'placeholder'}
    if not (directory/'poster.jpg').exists():
        source=directory/'backdrop.jpg'
        with Image.open(source) as image:
            image=ImageOps.pad(image.convert('RGB'),(720,1080),color='#e7edf7');out=io.BytesIO();image.save(out,'JPEG',quality=87);atomic_write(directory/'poster.jpg',out.getvalue())
        roles['poster']={'source':'local_frame_or_placeholder'}
    if season and not season_path.exists():shutil.copyfile(directory/'poster.jpg',season_path)
    current=directory/'metadata.json'
    if not current.exists():atomic_write(current,json.dumps(meta|{'_identity':identity},ensure_ascii=False).encode())
    atomic_write(manifest,json.dumps(saved|roles,ensure_ascii=False,indent=2).encode())
    return directory

def sync_item(emby,item_id,roles,force=False):
    item=emby.api('GET','/Items',params={'Ids':str(item_id),'Fields':'ImageTags','Limit':1}).json().get('Items',[])
    if not item:return 0
    item=item[0];known=db.setting('artwork_sync:'+str(item_id),{});changed=0;refresh=False
    infos=emby.api('GET','/Items/'+str(item_id)+'/Images').json()
    for role,path in roles.items():
        if not path or not Path(path).is_file():continue
        exists=bool(item.get('BackdropImageTags')) if role=='Backdrop' else bool(item.get('ImageTags',{}).get(role))
        content=Path(path).read_bytes();sha=digest(content.hex())
        tag=(item.get('BackdropImageTags') or [''])[0] if role=='Backdrop' else item.get('ImageTags',{}).get(role,'')
        if exists and (not force or known.get(role)==sha and known.get(role+':tag')==tag):continue
        image=next((x for x in infos if x.get('ImageType')==role and (role!='Backdrop' or int(x.get('ImageIndex') or 0)==0)),{})
        native=image.get('Path','')
        if native.startswith('/media/jianwei/'):
            # Emby intentionally mounts managed STRM/artwork read-only. Update
            # through our owned SSD mount, then ask Emby to reread its image tag.
            owned=local_path(config.ROOT/'library'/native.removeprefix('/media/jianwei/'),[config.ROOT/'library'],exists=False)
            if owned.suffix.lower() not in ('.jpg','.jpeg','.png','.webp'):raise ValueError('invalid owned artwork path')
            from .media import atomic_write
            atomic_write(owned,content);known[role]=sha;changed+=1;refresh=True
            db.save_setting('artwork_sync:'+str(item_id),known);continue
        from .adapters import UpstreamError
        for trial in range(2):
            try:
                emby.api('POST','/Items/'+str(item_id)+'/Images/'+role+('/0' if role=='Backdrop' else ''),headers={'Content-Type':'image/jpeg'},content=base64.b64encode(content));break
            except UpstreamError as error:
                if error.status not in (500,502,503,504) or trial:raise
                time.sleep(2)
        known[role]=sha;changed+=1
        db.save_setting('artwork_sync:'+str(item_id),known)
    if changed:db.save_setting('artwork_sync:'+str(item_id),known)
    if refresh:emby.api('POST','/Items/'+str(item_id)+'/Refresh',params={'Recursive':'false','MetadataRefreshMode':'Default','ImageRefreshMode':'Default','ReplaceAllMetadata':'false','ReplaceAllImages':'false'})
    if changed:
        current=emby.api('GET','/Items',params={'Ids':str(item_id),'Fields':'ImageTags','Limit':1}).json().get('Items',[])
        if current:
            for role in roles:known[role+':tag']=(current[0].get('BackdropImageTags') or [''])[0] if role=='Backdrop' else current[0].get('ImageTags',{}).get(role,'')
            db.save_setting('artwork_sync:'+str(item_id),known)
    return changed

def sync_missing_overview(emby,item_id,overview):
    """Fill empty season text without replacing existing or manually locked text."""
    if not str(overview or '').strip():return False
    fields='Overview,ProviderIds,Genres,Tags,Taglines,People,Studios,ProductionLocations,DateCreated,SortName,OriginalTitle'
    items=emby.api('GET','/Items',params={'Ids':str(item_id),'Fields':fields,'Limit':1}).json().get('Items',[])
    if len(items)!=1:return False
    current=items[0]
    if str(current.get('Id'))!=str(item_id) or not current.get('Name') or current.get('Overview') or current.get('LockData') or 'Overview' in current.get('LockedFields',[]):return False
    updated=dict(current);updated['Overview']=str(overview).strip()[:50000]
    emby.api('POST','/Items/'+str(item_id),json=updated)
    db.save_setting('metadata_text_sync:'+str(item_id),{'field':'Overview','source':'season_or_series_fallback','sha256':digest(updated['Overview'])})
    return True

def require_primary(emby,item_id,portrait=True):
    """Image tags alone are insufficient: prove the exact native image exists."""
    from .adapters import Deferred
    infos=emby.api('GET','/Items/'+str(item_id)+'/Images').json()
    image=next((r for r in infos if r.get('ImageType')=='Primary'),{})
    if not image or (portrait and int(image.get('Width') or 0)>=int(image.get('Height') or 0)):
        raise Deferred('封面尚未就绪，保留入库任务并等待图片同步',retry_after=60)
    response=emby.api('GET','/Items/'+str(item_id)+'/Images/Primary',params={'MaxWidth':120,'Quality':70})
    try:
        with Image.open(io.BytesIO(response.content)) as actual:actual.verify()
    except Exception:raise Deferred('封面读取尚未通过，保留入库任务并稍后重试',retry_after=60) from None

def sync(emby,series_id,identity,files,meta,force=False):
    from .media import asset_key
    directory=prepare(meta,identity,files[0] if len(files)==1 else None)
    sync_item(emby,series_id,{'Primary':directory/'poster.jpg','Backdrop':directory/'backdrop.jpg','Thumb':directory/'backdrop.jpg'},force)
    if identity.get('media_type')=='movie':
        # Multiple versions can be separate native items in the same folder.
        # Every mapped file needs its own Primary, not only find()[0].
        with db.tx() as c:
            ids=[row['emby_item_id'] for row in c.execute('SELECT DISTINCT emby_item_id FROM resources WHERE id=ANY(%s) AND emby_item_id<>\'\'',([uuid.UUID(str(f['id'])) for f in files],)).fetchall()]
        for item_id in ids:
            if str(item_id)!=str(series_id):sync_item(emby,item_id,{'Primary':directory/'poster.jpg','Backdrop':directory/'backdrop.jpg','Thumb':directory/'backdrop.jpg'},force)
    if identity.get('media_type')=='tv':
        seasons=emby.api('GET','/Shows/'+str(series_id)+'/Seasons').json().get('Items',[])
        for season in seasons:
            n=int(season.get('IndexNumber',0))
            if identity.get('season') and n!=int(identity['season']):continue
            sync_item(emby,season['Id'],{'Primary':directory/('season%02d-poster.jpg'%n),'Backdrop':directory/'backdrop.jpg','Thumb':directory/'backdrop.jpg'},force)
            season_meta=meta.get('_season') or next((s for s in meta.get('_seasons',[]) if int(s.get('season_number',0))==n),{})
            sync_missing_overview(emby,season['Id'],season_meta.get('overview') or meta.get('overview',''))
        for entry in files:
            with db.tx() as c:resource=c.execute('SELECT * FROM resources WHERE id=%s',(entry['id'],)).fetchone()
            if not resource or not resource['emby_item_id']:continue
            ident=resource['identity'];folder=prepare(meta,ident,entry)
            still=folder/('S%02dE%04d.jpg'%(int(ident.get('season') or 1),int(ident.get('episode') or 0)))
            sync_item(emby,resource['emby_item_id'],{'Primary':still,'Thumb':still,'Backdrop':still},force)
    if identity.get('media_type') in ('movie','tv'):
        require_primary(emby,series_id)
        from . import people
        people.enqueue(series_id,meta)
        if identity.get('media_type')=='movie':
            for item_id in ids:
                if str(item_id)!=str(series_id):require_primary(emby,item_id)
    return {'ok':True,'directory':str(directory)}
