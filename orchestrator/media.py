import json
import os
import re
import shutil
import time
import uuid
import xml.etree.ElementTree as ET
from pathlib import Path
from . import config, db
from .adapters import Adapter, UpstreamError
from .security import digest, local_path, safe_name

VIDEO = {'.mkv','.mp4','.avi','.m4v','.ts','.m2ts','.mov'}

def asset_key(identity):
    return ':'.join(str(identity.get(k,'')) for k in ('source','media_id','media_type','season','episode'))

def episode_number(name):
    match=re.search(r'(?i)S(\d{1,3})[ ._-]*E(\d{1,4})', name)
    return (int(match[1]),int(match[2])) if match else None

def matches(candidate, identity, titles):
    name=candidate['title']
    normal=lambda s: re.sub(r'[^\w]', '', s).casefold()
    if not any(normal(t) and normal(t) in normal(name) for t in titles):
        return False
    if identity.get('year') and str(identity['year']) not in name:
        return False
    if identity.get('media_type') in ('tv','series'):
        season=int(identity.get('season') or 1)
        m=re.search(r'(?i)S(\d{1,3})(?:\D|$)',name)
        if not m or int(m[1])!=season:
            return False
        if identity.get('episode'):
            return episode_number(name)==(season,int(identity['episode']))
    return True

def quality(name):
    n=name.lower()
    return {'resolution': '2160p' if re.search('2160|4k',n) else '1080p' if '1080' in n else '720p' if '720' in n else 'unknown',
            'hdr':bool(re.search('hdr|dolby.vision|dovi',n)), 'codec':'hevc' if re.search('hevc|x265|h265',n) else 'h264', 'bitrate':None}

def atomic_write(path, data):
    path.parent.mkdir(parents=True,exist_ok=True)
    temp=path.with_name(path.name+'.'+uuid.uuid4().hex+'.tmp')
    with temp.open('wb') as f:
        f.write(data)
        f.flush()
        os.fsync(f.fileno())
    os.replace(temp,path)

class TMDB(Adapter):
    def get(self,path):
        token=self.secret.get('token','')
        headers={'Authorization':'Bearer '+token} if len(token)>45 else {}
        params={'language':'zh-CN'}
        if not headers:
            params['api_key']=token
        return self.json('GET','/3/'+path,headers=headers,params=params)

    def test(self):
        self.get('configuration')
        return {'ok':True,'language':'zh-CN'}

    def metadata(self, identity):
        kind='movie' if identity['media_type']=='movie' else 'tv'
        data=self.get(kind+'/'+str(identity['media_id']))
        if kind=='tv':
            data['_season']=self.get('tv/'+str(identity['media_id'])+'/season/'+str(identity.get('season') or 1))
        return data

class TVDB(Adapter):
    def metadata(self,identity):
        login=self.json('POST','/v4/login',json={'apikey':self.secret.get('token',''),'pin':self.secret.get('pin','')})
        token=(login.get('data') or {}).get('token')
        if not token:
            raise UpstreamError('TVDB 授权失败',permanent=True)
        kind='movies' if identity['media_type']=='movie' else 'series'
        data=self.json('GET','/v4/'+kind+'/'+str(identity['media_id'])+'/extended',headers={'Authorization':'Bearer '+token}).get('data',{})
        return {'title':data.get('name'),'overview':data.get('overview'),'id':identity['media_id'],'_provider':'tvdb','_raw':data}

    def test(self):
        self.json('POST','/v4/login',json={'apikey':self.secret.get('token',''),'pin':self.secret.get('pin','')})
        return {'ok':True,'language':'zho'}

def metadata(identity, title, force=False):
    key=digest(asset_key(identity))
    directory=config.ROOT/'metadata'/key
    current=directory/'metadata.json'
    if current.exists() and not force:
        return json.loads(current.read_text(encoding='utf-8'))
    source=identity.get('source','tmdb')
    rows=db.connectors(source)
    if not rows:
        raise UpstreamError('尚未配置 '+source.upper()+' 元数据账号',permanent=True)
    if source not in ('tmdb','tvdb'):
        raise UpstreamError('该资料源尚不支持自动匹配，请指定 TMDB/TVDB ID',permanent=True)
    provider=TMDB(rows[0]) if source=='tmdb' else TVDB(rows[0])
    data=provider.metadata(identity)
    if not data.get('id'):
        raise UpstreamError('资料源未核实媒体身份',permanent=True)
    data['_identity']=identity
    data['_title']=data.get('title') or data.get('name') or title
    if current.exists():
        atomic_write(directory/('history/'+str(time.time_ns())+'.json'), current.read_bytes())
    atomic_write(current,json.dumps(data,ensure_ascii=False,indent=2).encode())
    # 海报独立于视频生命周期；下载失败保留元数据，允许后续重刮。
    if data.get('poster_path'):
        import httpx
        from .security import endpoint
        url='https://image.tmdb.org/t/p/w780'+data['poster_path']
        endpoint(url,hosts={'image.tmdb.org'})
        with httpx.Client(timeout=30,follow_redirects=False) as client:
            with client.stream('GET',url) as r:
                r.raise_for_status()
                raw=bytearray()
                for chunk in r.iter_bytes():
                    raw.extend(chunk)
                    if len(raw)>8*1024*1024:
                        raise UpstreamError('海报大小超出限制')
                atomic_write(directory/'poster.jpg',raw)
    return data

def expected_episodes(meta, identity):
    if identity.get('media_type')=='movie':
        return set()
    if identity.get('episode'):
        return {int(identity['episode'])}
    episodes=(meta.get('_season') or {}).get('episodes',[])
    # 未播出集同样留在待补齐范围内，不能把正在更新的一季提前完成。
    return {int(x['episode_number']) for x in episodes}

def nfo(meta, identity, filename=None):
    kind='movie' if identity.get('media_type')=='movie' else 'episodedetails' if filename else 'tvshow'
    root=ET.Element(kind)
    episode=episode_number(filename) if filename else None
    episode_meta=next((x for x in meta.get('_season',{}).get('episodes',[]) if episode and int(x.get('episode_number',0))==episode[1]),{})
    ET.SubElement(root,'title').text=episode_meta.get('name') or meta['_title']
    ET.SubElement(root,'plot').text=meta.get('overview','')
    provider_id=episode_meta.get('id') if filename else identity['media_id']
    if provider_id:
        ET.SubElement(root,'uniqueid',type=identity.get('source','tmdb'),default='true').text=str(provider_id)
    if filename:
        ep=episode_number(filename)
        if ep:
            ET.SubElement(root,'season').text=str(ep[0])
            ET.SubElement(root,'episode').text=str(ep[1])
    return ET.tostring(root,encoding='utf-8',xml_declaration=True)

def organize(job, files, meta):
    identity=job['identity']
    folder=safe_name(meta['_title'])+' ['+identity.get('source','tmdb')+'id='+str(identity['media_id'])+']'
    base=config.ROOT/'library'/('movies' if identity['media_type']=='movie' else 'tv')/folder
    base.mkdir(parents=True,exist_ok=True)
    paths=[]
    for entry in files:
        filename=safe_name(entry['name'])
        if identity['media_type']!='movie':
            ep=episode_number(filename)
            if not ep or ep[0]!=int(identity.get('season') or 1):
                raise UpstreamError('剧集文件没有明确的季集标记，需人工整理',permanent=True)
        target=base/filename
        if entry.get('connector_id'):
            target=target.with_suffix('.strm')
            # 网关内部源入口不会发布到管理域名。原始客户端仍先走旧后台鉴权。
            from .security import unseal
            import hmac, hashlib
            secret=unseal(db.setting('gateway_secret','')).get('token','')
            if len(secret)<32:
                raise UpstreamError('内部网关尚未绑定',permanent=True)
            sig=hmac.new(secret.encode(),entry['id'].encode(),hashlib.sha256).hexdigest()
            from urllib.parse import quote
            atomic_write(target,('http://jianwei-scheduler:8090/internal/source/'+entry['id']+'/'+quote(filename,safe='')+'?sig='+sig+'\n').encode())
        else:
            source=local_path(entry['path'],[config.ROOT/'downloads',config.ROOT/'library'])
            if source!=target and not target.exists():
                os.link(source,target)  # 保种源保留；上传后删除只针对独立暂存副本。
        atomic_write(target.with_suffix('.nfo'),nfo(meta,identity,filename if identity['media_type']!='movie' else None))
        paths.append(str(target))
    atomic_write(base/('movie.nfo' if identity['media_type']=='movie' else 'tvshow.nfo'),nfo(meta,identity))
    poster=config.ROOT/'metadata'/digest(asset_key(identity))/'poster.jpg'
    if poster.exists():
        atomic_write(base/'poster.jpg',poster.read_bytes())
    return paths

def cleanup(job, source, remote, resource_id, adapter):
    """校验回执先落库；硬链接、保种源和路径异常一律保留。"""
    p=local_path(source,[config.ROOT/'staging'])
    info=p.stat()
    if job['policy'].get('retain_seeding',True) and job['context'].get('seeding'):
        return 'retained_seeding'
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
