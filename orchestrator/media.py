import json
import httpx
import os
import re
import shutil
import time
import uuid
import xml.etree.ElementTree as ET
from contextlib import contextmanager
from pathlib import Path
from . import config, db
from .adapters import Adapter, UpstreamError, Deferred
from .security import digest, local_path, safe_name
from .records import tracked

AUDIO={'.flac','.mp3','.m4a','.aac','.wav','.ape','.ogg','.opus','.dsf'}
VIDEO = AUDIO | {'.mkv','.mp4','.avi','.m4v','.ts','.m2ts','.mov'}

def valid_identity(identity):
    if identity.get('source') in ('musicbrainz','local_music'):
        try:uuid.UUID(str(identity.get('media_id','')));return identity.get('media_type')=='music'
        except ValueError:return False
    try:return identity.get('source') in ('tmdb','tvdb') and int(identity.get('media_id',0))>0
    except (ValueError,TypeError):return False

def normalize_identity(identity):
    result=dict(identity)
    if result.get('media_type')=='tv' and result.get('episode') and not result.get('season'):
        data=metadata(result,str(result['media_id']))
        seasons=[s for s in data.get('_seasons',[]) if any(int(x.get('episode_number',0))==int(result['episode']) for x in s.get('episodes',[]))]
        if len(seasons)!=1:raise UpstreamError('指定单集时需选择季数，当前资料无法唯一判断所属季',permanent=True)
        result['season']=int(seasons[0]['season_number'])
    if result.get('episode'):
        result.pop('episode_start',None);result.pop('episode_end',None)
    return result

def asset_key(identity):
    base=':'.join(str(identity.get(k,'')) for k in ('source','media_id','media_type','season','episode'))
    if identity.get('episode_start') or identity.get('episode_end'):base+=':'+str(identity.get('episode_start',''))+'-'+str(identity.get('episode_end',''))
    return base

def episode_number(name):
    from .release_names import scope
    value=scope(name)
    if value.get('season') is not None and value.get('start') and not value.get('pack'):
        return value['season'],value['start']
    return None

def release_scope(name):
    from .release_names import scope
    return scope(name)

def candidate_scope(candidate):
    # Dianying labels a collection with a sample filename (often S01E01).
    # Its separate, canonical page scope describes the pack; individual files
    # are still checked after acquisition before any transfer is submitted.
    if candidate.get('kind')=='cloud_share' and ('dian_unlocked' in candidate or candidate.get('dian_scope')):
        value=release_scope(candidate.get('dian_scope') or candidate.get('alt_title',''))
        if value.get('season') is not None and (value.get('start') or value.get('pack')):return value
    return release_scope(candidate.get('title',''))

def entry_name(name,identity,title):
    if identity.get('media_type')=='tv' and identity.get('episode') and not episode_number(name):
        return safe_name(title)+'.S'+str(int(identity.get('season') or 1)).zfill(2)+'E'+str(int(identity['episode'])).zfill(2)+Path(name).suffix.lower()
    return name

def matches(candidate, identity, titles):
    name=candidate['title']
    from .release_names import title_matches
    alt_title=re.split(r'(?i)导演\s*[:：]|主演\s*[:：]|演员\s*[:：]|类别\s*[:：]|类型\s*[:：]|\b(?:Cast|Director)\s*:',candidate.get('alt_title',''))[0][:500]
    if not any(title_matches(name,t) or title_matches(alt_title,t) for t in titles if t):
        return False
    if identity.get('media_type')=='movie' and identity.get('year') and str(identity['year']) not in name:
        return False
    if identity.get('media_type') in ('tv','series'):
        season=int(identity.get('season') or 0)
        scope=candidate_scope(candidate)
        if not scope or not scope.get('start') and not scope.get('pack'):
            scope=release_scope(candidate.get('alt_title','')) or scope
        if scope.get('conflict'):return False
        m=re.search(r'(?i)S(\d{1,3})(?:\D|$)|第\s*(\d{1,3})\s*季',name)
        candidate_season=scope.get('season') if scope else int(m[1] or m[2]) if m else None
        if season and candidate_season!=season:
            return False
        if identity.get('episode'):
            return int(identity['episode']) in scope['episodes'] if scope.get('episodes') else scope.get('start',0)<=int(identity['episode'])<=scope.get('end',0) if scope.get('start') else bool(scope.get('pack') and scope.get('season')==season)
        if identity.get('episode_start') or identity.get('episode_end'):
            low=int(identity.get('episode_start') or 1);high=int(identity.get('episode_end') or low)
            if scope.get('episodes'):return all(x in scope['episodes'] for x in range(low,high+1))
            if scope.get('pack'):return not scope.get('start') or scope['start']<=low and scope['end']>=high
            ep=episode_number(name)
            return bool(ep and low<=ep[1]<=high)
    return True

def quality(name):
    n=name.lower()
    resolution=next((str(x)+'p' for x in (4320,2160,1440,1080,720,576,480,360,240,180) if re.search(r'(?<!\d)'+str(x)+r'[pi](?![a-z0-9])',n)),'4320p' if re.search(r'(?<![a-z0-9])8k(?![a-z0-9])',n) else '2160p' if re.search(r'(?<![a-z0-9])(?:4k|uhd)(?![a-z0-9])',n) else 'unknown')
    return {'resolution': resolution,
            'hdr':bool(re.search('hdr|dolby.vision|dovi',n)), 'codec':'hevc' if re.search(r'hevc|x265|h[ ._-]?265',n) else 'h264' if re.search(r'avc|x264|h[ ._-]?264',n) else 'unknown', 'bitrate':None}

def resolution_rank(value):
    match=re.match(r'(\d+)p$',value or '')
    return int(match[1]) if match else 0

def native_labels(labels,item):
    result=dict(labels)
    source=next(iter(item.get('MediaSources') or []),{})
    streams=item.get('MediaStreams') or source.get('MediaStreams') or []
    video=next((x for x in streams if x.get('Type')=='Video'),{})
    if video.get('Height'):
        width,height=int(video.get('Width') or 0),int(video['Height'])
        # Scope films may be cropped vertically; keep their encoded width tier.
        tier=next((h for w,h in ((7200,4320),(3600,2160),(2400,1440),(1800,1080),(1200,720)) if width>=w),height)
        result.update(resolution=str(tier)+'p',width=width,height=height)
    if video.get('Codec'):result['codec']=video['Codec']
    bitrate=source.get('Bitrate') or source.get('BitRate') or video.get('BitRate')
    if bitrate:result['bitrate']=int(bitrate)
    runtime=item.get('RunTimeTicks') or source.get('RunTimeTicks')
    if runtime:result['runtime_ticks']=int(runtime)
    return result

def atomic_write(path, data):
    if not path.is_symlink() and path.is_file() and path.stat().st_size==len(data) and len(data)<=8*1024**2 and path.read_bytes()==data:return
    path.parent.mkdir(parents=True,exist_ok=True)
    temp=path.with_name(path.name+'.'+uuid.uuid4().hex+'.tmp')
    with temp.open('wb') as f:
        f.write(data)
        f.flush()
        os.fsync(f.fileno())
    os.replace(temp,path)

class TMDB(Adapter):
    def get(self,path,language='zh-CN',**query):
        key=digest('tmdb-data:'+str(self.row['id'])+':'+path+':'+language+':'+json.dumps(query,sort_keys=True))
        from .security import unseal,seal
        with db.tx() as c:cached=c.execute('SELECT value FROM source_search_cache WHERE key=%s AND expires_at>now()',(key,)).fetchone()
        if cached and not getattr(self,'refresh',False):return unseal(cached['value'])
        token=self.secret.get('token','')
        headers={'Authorization':'Bearer '+token} if len(token)>45 else {}
        params={'language':language,**query}
        if not headers:
            params['api_key']=token
        value=self.json('GET','/3/'+path,headers=headers,params=params)
        with db.tx() as c:c.execute("INSERT INTO source_search_cache(key,value,expires_at) VALUES(%s,%s,now()+interval '15 minutes') ON CONFLICT(key) DO UPDATE SET value=excluded.value,expires_at=excluded.expires_at",(key,seal(value)))
        return value

    def test(self):
        self.get('configuration')
        return {'ok':True,'language':'zh-CN'}

    def metadata(self, identity):
        kind='movie' if identity['media_type']=='movie' else 'tv'
        data=self.get(kind+'/'+str(identity['media_id']),append_to_response='external_ids,credits')
        english=self.get(kind+'/'+str(identity['media_id']),language='en-US')
        data['_aliases']=list(dict.fromkeys(x for x in (english.get('title'),english.get('name'),english.get('original_title'),english.get('original_name')) if x))
        if kind=='tv':
            if identity.get('season'):
                data['_season']=self.get('tv/'+str(identity['media_id'])+'/season/'+str(identity['season']))
            else:
                from datetime import date
                data['_seasons']=[self.get('tv/'+str(identity['media_id'])+'/season/'+str(s['season_number'])) for s in data.get('seasons',[]) if int(s.get('season_number',0))>0 and s.get('air_date','9999')<=date.today().isoformat()][:100]
        return data

from .tvdb import TVDB

@contextmanager
def metadata_guard(identity):
    with db.tx() as connection:
        locked=connection.execute('SELECT pg_try_advisory_xact_lock(hashtextextended(%s,7)) AS locked',(asset_key(identity),)).fetchone()['locked']
        if not locked:raise Deferred('该媒体资料正在更新，请稍后重试',retry_after=5)
        yield


def snapshot_metadata(directory):
    current=local_path(directory/'metadata.json',[config.ROOT/'metadata'])
    if current.stat().st_size>4*1024*1024:raise UpstreamError('元数据快照超出容量限制',permanent=True)
    version=str(time.time_ns())
    poster=directory/'poster.jpg'
    if poster.exists():
        poster=local_path(poster,[config.ROOT/'metadata'])
        if poster.stat().st_size>8*1024*1024:raise UpstreamError('海报快照超出容量限制',permanent=True)
        atomic_write(directory/'history'/(version+'.jpg'),poster.read_bytes())
    # JSON written last is the commit marker for this bounded snapshot.
    atomic_write(directory/'history'/(version+'.json'),current.read_bytes())
    return version+'.json'


@tracked('scrape')
def metadata(identity, title, force=False):
    with metadata_guard(identity):
        return _metadata(identity,title,force)


def _metadata(identity, title, force=False):
    key=digest(asset_key(identity))
    directory=config.ROOT/'metadata'/key
    current=directory/'metadata.json'
    if current.exists() and not force:
        cached=json.loads(current.read_text(encoding='utf-8'))
        if cached.get('_identity',{}).get('metadata_links',{})!=identity.get('metadata_links',{}):
            from .providers import supplement
            cached=supplement(cached,identity);cached['_identity']=identity
            atomic_write(current,json.dumps(cached,ensure_ascii=False,indent=2).encode())
        if identity.get('source','tmdb')=='tmdb' and '_aliases' not in cached:
            rows=db.connectors('tmdb')
            if rows:
                kind='movie' if identity['media_type']=='movie' else 'tv'
                english=TMDB(rows[0]).get(kind+'/'+str(identity['media_id']),language='en-US')
                cached['_aliases']=list(dict.fromkeys(x for x in (english.get('title'),english.get('name'),english.get('original_title'),english.get('original_name')) if x))
                atomic_write(current,json.dumps(cached,ensure_ascii=False,indent=2).encode())
        return cached
    source=identity.get('source','tmdb')
    rows=db.connectors(source)
    if source in ('musicbrainz','local_music'):
        from . import music
        data=music.local_metadata(identity) if source=='local_music' else music.metadata(identity)
    elif not rows:
        raise UpstreamError('尚未配置 '+source.upper()+' 元数据账号',permanent=True)
    if source not in ('tmdb','tvdb','musicbrainz','local_music'):
        raise UpstreamError('该资料源尚不支持自动匹配，请指定 TMDB/TVDB ID',permanent=True)
    if source not in ('musicbrainz','local_music'):
        provider=TMDB(rows[0]) if source=='tmdb' else TVDB(rows[0])
        provider.refresh=force
        data=provider.metadata(identity)
    if not data.get('id'):
        raise UpstreamError('资料源未核实媒体身份',permanent=True)
    from .providers import supplement
    data=supplement(data,identity)
    data['_identity']=identity
    data['_title']=data.get('title') or data.get('name') or title
    if current.exists():
        snapshot_metadata(directory)
    atomic_write(current,json.dumps(data,ensure_ascii=False,indent=2).encode())
    from . import artwork
    artwork.prepare(data,identity)

    return data

def expected_episodes(meta, identity):
    if identity.get('media_type') in ('movie','music'):
        return set()
    if identity.get('episode'):
        return {int(identity['episode'])}
    if identity.get('season') and identity.get('episode_start') and identity.get('episode_end'):
        return set(range(int(identity['episode_start']),int(identity['episode_end'])+1))
    from datetime import datetime
    from zoneinfo import ZoneInfo
    today=datetime.now(ZoneInfo('Asia/Shanghai')).date().isoformat()
    seasons=[meta['_season']] if meta.get('_season') else meta.get('_seasons',[])
    episodes=[x for s in seasons for x in s.get('episodes',[]) if x.get('air_date') and x['air_date']<=today]
    low=int(identity.get('episode_start') or 1);high=int(identity.get('episode_end') or identity.get('episode_start') or 10000)
    if not identity.get('season'):
        return {int(s.get('season_number',0))*100000+int(x['episode_number']) for s in seasons for x in s.get('episodes',[]) if x.get('air_date') and x['air_date']<=today and low<=int(x['episode_number'])<=high}
    return {int(x['episode_number']) for x in episodes if low<=int(x['episode_number'])<=high}


def sync_season_covers(emby,series_id,identity,force=False):
    """Virtual seasons have no folder; explicitly attach persisted local art."""
    import base64
    if identity.get('media_type')!='tv':return 0
    directory=config.ROOT/'metadata'/digest(asset_key(identity))
    seasons=emby.api('GET','/Shows/'+str(series_id)+'/Seasons',params={'Fields':'ImageTags'}).json().get('Items',[])
    count=0
    for season in seasons[:100]:
        number=int(season.get('IndexNumber',0))
        if identity.get('season') and number!=int(identity['season']):continue
        poster=directory/('season%02d-poster.jpg'%number)
        if not poster.is_file() or season.get('ImageTags',{}).get('Primary') and not force:continue
        poster=local_path(poster,[config.ROOT/'metadata'])
        if poster.stat().st_size>8*1024*1024:raise UpstreamError('季海报超出容量限制',permanent=True)
        emby.api('POST','/Items/'+str(season['Id'])+'/Images/Primary',headers={'Content-Type':'image/jpeg'},content=base64.b64encode(poster.read_bytes()))
        count+=1
    return count

def nfo(meta, identity, filename=None,size=0):
    kind='album' if identity.get('media_type')=='music' else 'movie' if identity.get('media_type')=='movie' else 'episodedetails' if filename else 'tvshow'
    root=ET.Element(kind)
    episode=episode_number(filename) if filename else None
    season_meta=meta.get('_season') or next((s for s in meta.get('_seasons',[]) if episode and s.get('season_number')==episode[0]),{})
    episode_meta=next((x for x in season_meta.get('episodes',[]) if episode and int(x.get('episode_number',0))==episode[1]),{})
    ET.SubElement(root,'title').text=episode_meta.get('name') or (meta['_title']+' 第'+str(episode[1])+'集' if episode else meta['_title'])
    ET.SubElement(root,'plot').text=episode_meta.get('overview') or meta.get('overview','')
    original=meta.get('original_title') or meta.get('original_name')
    if original:ET.SubElement(root,'originaltitle').text=original
    date=episode_meta.get('air_date') or meta.get('release_date') or meta.get('first_air_date') or ''
    if date:
        ET.SubElement(root,'year').text=date[:4]
        ET.SubElement(root,'aired' if filename else 'premiered').text=date
    if meta.get('vote_average') is not None:
        ET.SubElement(root,'rating').text=str(meta['vote_average'])
        ET.SubElement(root,'votes').text=str(meta.get('vote_count',0))
    for genre in meta.get('genres',[]):
        if genre.get('name'):ET.SubElement(root,'genre').text=genre['name']
    for company in meta.get('production_companies',[])[:8]:
        if company.get('name'):ET.SubElement(root,'studio').text=company['name']
    for country in meta.get('production_countries',[]):
        if country.get('name'):ET.SubElement(root,'country').text=country['name']
    if size>0:ET.SubElement(root,'filesize').text=str(int(size))
    for person in (meta.get('credits') or {}).get('cast',[])[:30]:
        if not person.get('name'):continue
        actor=ET.SubElement(root,'actor');ET.SubElement(actor,'name').text=person['name'];ET.SubElement(actor,'role').text=person.get('character','')
        if person.get('id'):ET.SubElement(actor,'tmdbid').text=str(person['id'])
    if not filename:
        ET.SubElement(root,'thumb',aspect='poster').text='poster.jpg'
        art=ET.SubElement(root,'fanart');ET.SubElement(art,'thumb').text='backdrop.jpg'
    provider_id=episode_meta.get('id') if filename else identity['media_id']
    if provider_id:
        ET.SubElement(root,'uniqueid',type='MusicBrainzReleaseGroup' if identity.get('source')=='musicbrainz' else identity.get('source','tmdb'),default='true').text=str(provider_id)
    if filename:
        ep=episode_number(filename)
        if ep:
            ET.SubElement(root,'season').text=str(ep[0])
            ET.SubElement(root,'episode').text=str(ep[1])
    return ET.tostring(root,encoding='utf-8',xml_declaration=True)

@tracked('organize')
def organize(job, files, meta):
    # Independent queue lanes may target episodes of the same show. Serialize
    # its file decisions and manifest merge across processes; crash closes flock.
    import fcntl
    identity=job['identity']
    key=':'.join(str(identity.get(k,'')) for k in ('library_id','source','media_id','media_type'))
    locks=local_path(config.ROOT/'metadata'/'_locks',[config.ROOT/'metadata'],exists=False)
    locks.mkdir(parents=True,exist_ok=True)
    fd=os.open(locks/(digest(key)+'.lock'),os.O_CREAT|os.O_RDWR|os.O_NOFOLLOW,0o600)
    with os.fdopen(fd,'a') as guard:
        try:fcntl.flock(guard,fcntl.LOCK_EX|fcntl.LOCK_NB)
        except BlockingIOError:raise Deferred('同一作品正在整理，稍后自动合并文件清单',retry_after=5)
        return _organize(job,files,meta)

def _organize(job,files,meta):
    identity=job['identity']
    folder=safe_name(meta['_title'])+' ['+identity.get('source','tmdb')+'id='+str(identity['media_id'])+']'
    from . import libraries
    base=libraries.location(identity,meta,folder)
    base.mkdir(parents=True,exist_ok=True)
    paths=[]
    for entry in files:
        filename=safe_name(entry['name'])
        if identity['media_type']=='tv':
            ep=episode_number(filename)
            if not ep or (identity.get('season') and ep[0]!=int(identity['season'])):
                raise UpstreamError('剧集文件没有明确的季集标记，需人工整理',permanent=True)
        season_dir=base/('Season %02d'%ep[0]) if identity['media_type']=='tv' else base
        target=base/filename if (base/filename).exists() or (base/filename).with_suffix('.strm').exists() else season_dir/filename
        with db.tx() as c:saved=c.execute('SELECT labels,emby_item_id,verified_at FROM resources WHERE id=%s',(entry['id'],)).fetchone()
        existing=(saved or {}).get('labels',{}).get('library_path')
        if existing and Path(existing).is_relative_to(base):
            existing=local_path(existing,[config.ROOT/'library'],exists=False)
            target=existing
        if entry.get('connector_id'):
            target=target.with_suffix('.strm')
            reuse=bool(existing and saved['emby_item_id'] and saved['verified_at'] and saved['labels'].get('replica_of') and target.is_file())
            if target.is_file() and not reuse and entry['id'] not in target.read_text(encoding='utf-8'):
                target=target.with_name(target.stem+'.'+entry['id'][:8]+target.suffix)
                entry['name']=target.stem+Path(entry['name']).suffix
            # 网关内部源入口不会发布到管理域名。原始客户端仍先走旧后台鉴权。
            from .security import unseal
            import hmac, hashlib
            secret=unseal(db.setting('gateway_secret','')).get('token','')
            if len(secret)<32:
                raise UpstreamError('内部网关尚未绑定',permanent=True)
            sig=hmac.new(secret.encode(),entry['id'].encode(),hashlib.sha256).hexdigest()
            from urllib.parse import quote
            if not reuse:atomic_write(target,('http://jianwei-scheduler:8090/internal/source/'+entry['id']+'/'+quote(filename,safe='')+'?sig='+sig+'\n').encode())
        else:
            source=local_path(entry['path'],[config.ROOT/'downloads',config.ROOT/'library'])
            target.parent.mkdir(parents=True,exist_ok=True)
            if source!=target and not target.exists():
                os.link(source,target)  # 保种源保留；上传后删除只针对独立暂存副本。
        atomic_write(target.with_suffix('.nfo'),nfo(meta,identity,filename if identity['media_type']=='tv' else None,int(entry.get('size',0))))
        from . import artwork
        art_identity=dict(identity)
        if identity['media_type']=='tv':
            for key in ('episode_start','episode_end'):art_identity.pop(key,None)
            art_identity.update(season=ep[0],episode=ep[1])
        art=artwork.prepare(meta,art_identity,entry)
        if identity['media_type']=='movie':
            # Emby ignores folder-wide art for some multi-movie directories.
            for role,suffix in [('poster','-poster.jpg'),('backdrop','-fanart.jpg'),('backdrop','-landscape.jpg')]:
                if (art/(role+'.jpg')).is_file():atomic_write(target.with_name(target.stem+suffix),(art/(role+'.jpg')).read_bytes())
        if identity['media_type']=='tv':
            still=art/('S%02dE%04d.jpg'%ep)
            if still.is_file():atomic_write(target.with_name(target.stem+'-thumb.jpg'),still.read_bytes())
        backdrop=art/'backdrop.jpg'
        if backdrop.is_file():atomic_write(base/'backdrop.jpg',backdrop.read_bytes());atomic_write(base/'thumb.jpg',backdrop.read_bytes())
        paths.append(str(target))
        with db.tx() as c:
            c.execute('UPDATE resources SET labels=labels||%s WHERE id=%s',(__import__('psycopg.types.json',fromlist=['Jsonb']).Jsonb({'library_path':str(target),'metadata_path':str(art),'category':libraries.classify(identity,meta)}),entry['id']))
    atomic_write(base/('album.nfo' if identity['media_type']=='music' else 'movie.nfo' if identity['media_type']=='movie' else 'tvshow.nfo'),nfo(meta,identity,size=sum(int(f['size']) for f in files) if identity['media_type']=='movie' else 0))
    poster=config.ROOT/'metadata'/digest(asset_key(identity))/'poster.jpg'
    if poster.exists():
        atomic_write(base/'poster.jpg',poster.read_bytes())
    for season in ([meta['_season']] if meta.get('_season') else meta.get('_seasons',[])):
        number=int(season.get('season_number',0));saved=config.ROOT/'metadata'/digest(asset_key(identity))/('season%02d-poster.jpg'%number)
        if saved.is_file():
            atomic_write(base/('season%02d-poster.jpg'%number),saved.read_bytes())
            season_folder=base/('Season %02d'%number)
            if season_folder.is_dir():
                atomic_write(season_folder/'poster.jpg',saved.read_bytes())
                detail=ET.Element('season');ET.SubElement(detail,'title').text=season.get('name') or '第'+str(number)+'季';ET.SubElement(detail,'seasonnumber').text=str(number);ET.SubElement(detail,'plot').text=season.get('overview') or meta.get('overview','');ET.SubElement(detail,'thumb',aspect='poster').text='poster.jpg'
                atomic_write(season_folder/'season.nfo',ET.tostring(detail,encoding='utf-8',xml_declaration=True))
    manifest=base/'resource-manifest.json';previous=json.loads(manifest.read_text(encoding='utf-8')).get('files',[]) if manifest.is_file() else []
    merged={f.get('id') or f['name']:f for f in previous}
    merged.update({f['id']:{'id':f['id'],'name':f['name'],'size':int(f['size']),'labels':quality(f['name'])} for f in files})
    atomic_write(manifest,json.dumps({'identity':{k:v for k,v in identity.items() if k!='episode'},'files':list(merged.values())},ensure_ascii=False,indent=2).encode())
    from . import subtitles
    for entry in files:subtitles.enqueue(uuid.UUID(entry['id']))
    return paths

def cleanup(job, source, remote, resource_id, adapter):
    """校验回执先落库；硬链接、保种源和路径异常一律保留。"""
    p=local_path(source,[config.ROOT/'staging'])
    info=p.stat()
    if job['policy'].get('retain_seeding',True) and job['context'].get('seeding'):
        copy=next((f for f in job['context'].get('files',[]) if f.get('staging')==str(p) and f.get('source')),None)
        if not copy:return 'retained_seeding'
        original=local_path(copy['source'],[config.ROOT/'downloads',config.ROOT/'staging'])
        if os.path.samefile(original,p) or original.stat().st_size!=info.st_size:return 'retained_seeding'
    if info.st_nlink!=1:
        return 'retained_hardlink'
    if time.time()-info.st_mtime<30:
        raise UpstreamError('暂存文件仍在变化，延后安全清理')
    remote_info=adapter.stat(remote)
    if int(remote_info.get('size',-1))!=info.st_size or remote_info.get('is_dir'):
        raise UpstreamError('远端文件校验失败，保留本地文件')
    with db.tx() as c:
        resource=c.execute('SELECT * FROM resources WHERE id=%s AND available AND verified_at IS NOT NULL',(resource_id,)).fetchone()
        if not resource or resource['size']!=info.st_size:
            raise UpstreamError('资源映射尚未持久化，保留本地文件')
        meta=config.ROOT/'metadata'/digest(asset_key(job['identity']))/'metadata.json'
        if not meta.exists():
            raise UpstreamError('元数据尚未持久化，保留本地文件')
        proof={'size':info.st_size,'mtime_ns':info.st_mtime_ns,'inode':info.st_ino,'device':info.st_dev,
               'remote':remote,'resource_id':str(resource_id),'metadata':digest(meta.read_text(encoding='utf-8'))}
        from psycopg.types.json import Jsonb
        c.execute("INSERT INTO cleanup_receipts(job_id,path,proof) VALUES(%s,%s,%s) ON CONFLICT(job_id,path) DO NOTHING",(job['id'],str(p),Jsonb(proof)))
    # 删除前再次检查同一 inode/mtime/size；不遍历目录，也不触碰下载/保种目录。
    now=p.stat()
    if (now.st_ino,now.st_dev,now.st_size,now.st_mtime_ns,now.st_nlink)!=(info.st_ino,info.st_dev,info.st_size,info.st_mtime_ns,1):
        raise UpstreamError('文件在安全清理前发生变化')
    p.unlink()
    with db.tx() as c:
        c.execute("UPDATE cleanup_receipts SET state='deleted',completed_at=now() WHERE job_id=%s AND path=%s",(job['id'],str(p)))
    return 'deleted'
