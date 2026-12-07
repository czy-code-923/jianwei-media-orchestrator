"""Bounded subtitle sidecars on SSD; never download video to discover subtitles."""
import hashlib,json,posixpath,re,time,uuid
from pathlib import Path
from urllib.parse import urljoin,urlsplit
import httpx
from psycopg.types.json import Jsonb
from . import db,config,media
from .adapters import OpenList,UpstreamError,Deferred
from .security import cloud_path,digest,endpoint,local_path,redacted_error

EXT={'.srt','.ass','.ssa','.vtt','.sub','.idx'}
MAX_BYTES=8*1024*1024
FOLDERS={'subs','subtitles','subtitle','字幕','外挂字幕'}


def observe(c,account,path,entry):
    size=int(entry.get('size') or 0)
    if Path(path).suffix.lower() not in EXT or not 0<size<=MAX_BYTES:return
    stamp=digest(json.dumps([size,entry.get('modified'),entry.get('hash_info',{})],sort_keys=True))
    c.execute('INSERT INTO subtitle_files(connector_id,path,size,fingerprint) VALUES(%s,%s,%s,%s) ON CONFLICT(connector_id,path) DO UPDATE SET size=excluded.size,fingerprint=excluded.fingerprint,seen_at=now()',(account['id'],path,size,stamp))
    parent=Path(path).parent
    if parent.name.casefold() in FOLDERS:parent=parent.parent
    c.execute("INSERT INTO subtitle_jobs(resource_id) SELECT id FROM resources WHERE connector_id=%s AND available AND retired_at IS NULL AND emby_item_id<>'' AND path LIKE %s ON CONFLICT(resource_id) DO UPDATE SET state='queued',next_run=now() WHERE subtitle_jobs.state='completed' AND subtitle_jobs.updated_at<now()-interval '6 hours'",(account['id'],str(parent).replace('%','\\%').replace('_','\\_')+'/%'))



def enqueue(rid):
    with db.tx() as c:c.execute("INSERT INTO subtitle_jobs(resource_id) SELECT id FROM resources WHERE id=%s ON CONFLICT(resource_id) DO UPDATE SET state='queued',next_run=now(),error='',attempts=0 WHERE subtitle_jobs.state IN ('completed','failed')",(rid,))


def discover(account,folder):
    # Per-directory gate, no force refresh, no recursive traversal. New index
    # snapshots add sidecars independently, including files added after import.
    key='subtitle-dir:'+digest(str(account['id'])+'\0'+folder)
    gate=db.setting(key,{})
    if time.time()-gate.get('seen',0)<21600:return
    drive=OpenList(account);data=drive.list(folder,1);content=data.get('content')
    if content is None and data.get('total')==0:content=[]
    if not isinstance(content,list):raise UpstreamError('字幕目录快照尚未就绪')
    folders=[]
    with db.tx() as c:
        for entry in content:
            name=entry.get('name','')
            if not name or '/' in name or '\\' in name or name in ('.','..'):continue
            if entry.get('is_dir') and name.casefold() in FOLDERS:folders.append(folder+'/'+name)
            else:observe(c,account,folder+'/'+name,entry)
    # Leave large directories to the existing persistent pagination scanner.
    for subfolder in folders[:3]:
        listing=drive.list(subfolder,1)
        with db.tx() as c:
            for entry in (listing.get('content') or [])[:100]:
                name=entry.get('name','')
                if name and '/' not in name and '\\' not in name and not entry.get('is_dir'):observe(c,account,subfolder+'/'+name,entry)
    db.save_setting(key,{'seen':int(time.time())})


def language(name):
    low=name.casefold();tags=[]
    # Prefer explicit script markers, then ISO and ordinary language labels.
    if re.search(r'zh[-_. ]?hant|cht|繁体|繁體',low):tags.append('chi')
    elif re.search(r'zh[-_. ]?hans|chs|简体|簡體|中字|中文|\b(?:zh|zho|chi)\b',low):tags.append('chi')
    elif re.search(r'\b(?:en|eng|english)\b',low):tags.append('eng')
    elif re.search(r'\b(?:ja|jpn|japanese)\b',low):tags.append('jpn')
    elif re.search(r'\b(?:ko|kor|korean)\b',low):tags.append('kor')
    elif re.search(r'\b(?:ru|rus|russian)\b',low):tags.append('rus')
    for flag in ('forced','default','sdh'):
        if re.search(r'(?i)(?:^|[ ._-])'+flag+r'(?:$|[ ._-])',name):tags.append(flag)
    return tags


def matches(resource,path):
    original=Path(resource['path']);sub=Path(path)
    if sub.parent!=original.parent and not(sub.parent.parent==original.parent and sub.parent.name.casefold() in FOLDERS):return False
    def norm(s):return re.sub(r'[\W_]+','',s.casefold())
    if sub.stem.casefold()==original.stem.casefold() or sub.stem.casefold().startswith(original.stem.casefold()+'.'):return True
    a=media.episode_number(original.name);b=media.episode_number(sub.name)
    if a and b:return a==b
    if a or b:return False
    # A single-film sidecar must actually share the title; no arbitrary srt.
    stripped=re.sub(r'(?i)[ ._-]+(?:chs|cht|zh|zh-hans|zh-hant|chi|eng|en|forced|default|sdh)(?:[ ._-].*)?$','',sub.stem)
    return norm(stripped)==norm(original.stem)


def read(account,path,size):
    # The OpenList authenticated /p reference is only used server-side for a
    # tiny known subtitle. Neither management credentials nor URL reach users.
    from .adapters import NeedsProxy,CloudObjectMissing
    drive=OpenList(account)
    try:value={'url':drive.link(path,'JianweiSubtitle/1'),'headers':{},'host':'','allow_private':False}
    except (NeedsProxy,CloudObjectMissing):value=drive.proxy_link(path,'JianweiSubtitle/1')
    target=value['url'];raw=bytearray();headers={'User-Agent':'JianweiSubtitle/1',**value['headers']}
    with httpx.Client(timeout=20,trust_env=False,follow_redirects=False) as client:
        for _ in range(4):
            endpoint(target,allow_private=bool(value.get('allow_private')) and urlsplit(target).hostname==value['host'])
            with client.stream('GET',target,headers=headers) as response:
                if response.status_code in (301,302,303,307,308):target=urljoin(target,response.headers['location']);headers={'User-Agent':'JianweiSubtitle/1'};continue
                if response.status_code!=200:raise UpstreamError('字幕文件读取暂未完成',response.status_code)
                if 'text/html' in response.headers.get('content-type',''):raise UpstreamError('字幕来源返回网页，未保存')
                for chunk in response.iter_bytes():
                    raw.extend(chunk)
                    if len(raw)>MAX_BYTES or len(raw)>size:raise UpstreamError('字幕超出大小预算，未保存',permanent=True)
                if len(raw)!=size:raise UpstreamError('字幕文件大小未通过校验')
                return bytes(raw)
    raise UpstreamError('字幕重定向过多',permanent=True)


def process(resource,discover_missing=True):
    if resource['labels'].get('owned_replica'):return 0
    mapping=resource['labels'].get('library_path')
    if not mapping:return 0
    target=local_path(mapping,[config.ROOT/'library']);cid=resource['connector_id'];folder=posixpath.dirname(resource['path'])
    account=next((a for a in db.connectors('openlist') if a['id']==cid),None) if cid else None
    if cid and not account:raise Deferred('字幕来源账号已停用，保留待处理记录',retry_after=600)
    if account and discover_missing:discover(account,folder)
    if account:
        with db.tx() as c:files=c.execute('SELECT * FROM subtitle_files WHERE connector_id=%s AND path LIKE %s ORDER BY path LIMIT 1000',(cid,folder.replace('%','\\%').replace('_','\\_')+'/%')).fetchall()
        files=[f for f in files if matches(resource,f['path'])][:24]
    else:
        original=local_path(resource['path'],[config.ROOT/'downloads',config.ROOT/'staging',config.ROOT/'library'])
        files=[{'path':str(p),'size':p.stat().st_size,'fingerprint':digest(str(p.stat().st_mtime_ns))} for p in original.parent.iterdir() if p.is_file() and p.suffix.lower() in EXT and p.stat().st_size<=MAX_BYTES and matches(resource,str(p))][:24]
    saved=dict(resource['labels'].get('subtitles',{}));changed=0
    for f in files:
        key=digest(f['path']);track=digest(str(Path(f['path']).with_suffix('')))[:8];prior=saved.get(key,{});suffix=Path(f['path']).suffix.lower()
        sub_stem=Path(f['path']).stem;original_stem=Path(resource['path']).stem
        suffix_text=sub_stem[len(original_stem):] if sub_stem.casefold().startswith(original_stem.casefold()) else sub_stem
        tags=language(suffix_text);name=target.stem+'.'+'.'.join([*tags,track])+suffix;dest=target.with_name(name)
        if prior.get('fingerprint')==f['fingerprint'] and prior.get('local_path') and Path(prior['local_path']).is_file():continue
        raw=read(account,f['path'],f['size']) if account else local_path(f['path'],[original.parent]).read_bytes()
        if suffix in {'.srt','.ass','.ssa','.vtt'}:
            text=None
            for encoding in ('utf-8-sig','utf-16','gb18030','big5'):
                try:text=raw.decode(encoding);break
                except (UnicodeError,LookupError):continue
            if text is None or '\x00' in text:raise UpstreamError('字幕文本编码未识别，请手动核对',permanent=True)
            raw=text.encode('utf-8')
            dialogue=' '.join(line.split(',',9)[-1] for line in text.splitlines() if line.casefold().startswith('dialogue:')) if suffix in ('.ass','.ssa') else text
            if not any(t in tags for t in ('chi','eng','jpn','kor','rus')) and re.search(r'[\u3400-\u9fff]',dialogue):
                tags=['chi',*tags];dest=target.with_name(target.stem+'.'+'.'.join([*tags,track])+suffix)
        media.atomic_write(dest,raw);saved[key]={'fingerprint':f['fingerprint'],'local_path':str(dest),'source_path':f['path'],'bytes':len(raw)};changed+=1
    patch={'subtitles':saved,'subtitles_checked_at':int(time.time())}
    if changed:patch['subtitles_notified_at']=0
    with db.tx() as c:c.execute('UPDATE resources SET labels=labels||%s WHERE id=%s',(Jsonb(patch),resource['id']))
    if (changed or saved and not resource['labels'].get('subtitles_notified_at')) and resource['emby_item_id']:
        rows=db.connectors('emby')
        if rows:
            media_refresh(rows[0],resource['emby_item_id'],target)
            with db.tx() as c:c.execute('UPDATE resources SET labels=labels||%s WHERE id=%s',(Jsonb({'subtitles_notified_at':int(time.time())}),resource['id']))
    return changed


def media_refresh(row,item,target):
    from .adapters import Emby
    emby=Emby(row);emby.changed([str(target).replace(str(config.ROOT/'library'),'/media/jianwei')])
    emby.api('POST','/Items/'+item+'/Refresh',params={'Recursive':'false','MetadataRefreshMode':'ValidationOnly','ImageRefreshMode':'ValidationOnly','ReplaceAllMetadata':'false','ReplaceAllImages':'false'})


def one():
    from .background_budget import busy
    if busy():return False
    with db.tx() as c:
        row=c.execute("SELECT s.*,r.id,r.path,r.connector_id,r.emby_item_id,r.labels FROM subtitle_jobs s JOIN resources r ON r.id=s.resource_id WHERE s.state='queued' AND s.next_run<=now() AND (s.lease_until IS NULL OR s.lease_until<now()) AND r.available AND r.retired_at IS NULL ORDER BY s.next_run FOR UPDATE OF s SKIP LOCKED LIMIT 1").fetchone()
        if not row:return False
        c.execute("UPDATE subtitle_jobs SET lease_until=now()+interval '3 minutes' WHERE resource_id=%s",(row['resource_id'],))
    try:
        n=process(row)
        with db.tx() as c:
            c.execute("UPDATE subtitle_jobs SET state='completed',error='',lease_until=NULL,updated_at=now() WHERE resource_id=%s",(row['resource_id'],))
            if n:db.audit('subtitles_imported','外挂字幕已按STRM标准名保存SSD并定向刷新Emby',row['resource_id'],{'count':n},conn=c)
    except Exception as error:
        waiting=isinstance(error,Deferred);attempt=row['attempts']+(not waiting)
        if attempt>=5 or getattr(error,'permanent',False):db.audit('subtitles_error',redacted_error(error),row['resource_id'])
        with db.tx() as c:c.execute("UPDATE subtitle_jobs SET state=%s,attempts=%s,error=%s,lease_until=NULL,next_run=now()+%s*interval '1 second',updated_at=now() WHERE resource_id=%s",('failed' if attempt>=5 or getattr(error,'permanent',False) else 'queued',attempt,redacted_error(error),max(30,getattr(error,'retry_after',60)),row['resource_id']))
    return True



def install(app,admin):
    from fastapi import Depends
    from pydantic import BaseModel,Field
    class Batch(BaseModel):ids:list[uuid.UUID]=Field(min_length=1,max_length=100)
    @app.post('/api/resources/subtitles',dependencies=[Depends(admin)])
    def repair(body:Batch):
        with db.tx() as c:
            rows=c.execute("SELECT id FROM resources WHERE id=ANY(%s) AND retired_at IS NULL AND available AND labels ? 'library_path'",(body.ids,)).fetchall()
        for row in rows:enqueue(row['id'])
        return {'ok':True,'message':'已排队检查 '+str(len(rows))+' 个资源的外挂字幕；按目录缓存与账号预算执行，不下载视频'}
