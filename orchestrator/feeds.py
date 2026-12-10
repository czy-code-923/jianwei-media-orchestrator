"""有界 RSS 与网盘分享订阅。分享口令和 RSS 凭据只存加密字段。"""
import json
import posixpath
import re
import time
import threading
import uuid
import xml.etree.ElementTree as ET
from pathlib import Path
from urllib.parse import urlsplit,parse_qs
import httpx
from fastapi import Depends,HTTPException
from pydantic import BaseModel,Field
from psycopg.types.json import Jsonb
from . import db,cloud,media,workflow,config
from .adapters import OpenList,UpstreamError,Deferred,account_slot
from .security import endpoint,seal,unseal,digest,safe_name,redacted_error,cloud_path

PROVIDERS={'115cdn.com':'115','115.com':'115','anxia.com':'115','alipan.com':'aliyun','aliyundrive.com':'aliyun','pan.quark.cn':'quark','drive.uc.cn':'uc','pan.baidu.com':'baidu','drive.google.com':'google','1drv.ms':'onedrive','onedrive.live.com':'onedrive'}

def identify(url):
    parsed=urlsplit(url.strip())
    if parsed.scheme!='https' or parsed.username or parsed.password or not parsed.hostname:raise ValueError('请输入有效的 HTTPS 订阅或分享地址')
    host=parsed.hostname.lower()
    provider=next((v for k,v in PROVIDERS.items() if host==k or host.endswith('.'+k)),None)
    if host.endswith('.sharepoint.com'):provider='onedrive'
    return {'provider':provider or 'rss','host':host,'kind':'share' if provider else 'rss'}

def parse_rss(raw):
    if len(raw)>2*1024*1024 or b'<!DOCTYPE' in raw.upper() or b'<!ENTITY' in raw.upper():raise ValueError('RSS 内容超出限制或包含不安全声明')
    root=ET.fromstring(raw)
    entries=[]
    for item in list(root.findall('.//item'))+list(root.findall('{http://www.w3.org/2005/Atom}entry')):
        def text(name):return item.findtext(name) or item.findtext('{http://www.w3.org/2005/Atom}'+name) or ''
        enclosure=item.find('enclosure')
        link=text('link')
        if enclosure is not None:link=enclosure.get('url',link)
        if not link:
            atom=item.find('{http://www.w3.org/2005/Atom}link')
            if atom is not None:link=atom.get('href','')
        if not link:continue
        size=int(enclosure.get('length','0') or 0) if enclosure is not None else 0
        entries.append({'title':text('title')[:500],'url':link,'guid':text('guid') or text('id') or link,'size':size})
        if len(entries)>=200:break
    return entries

def fetch_rss(url):
    endpoint(url)
    with httpx.Client(timeout=30,follow_redirects=False,trust_env=False) as client:
        with client.stream('GET',url,headers={'User-Agent':'JianweiMedia/1'}) as response:
            if response.status_code!=200:raise UpstreamError('RSS 请求暂未成功',response.status_code,600)
            raw=bytearray()
            for chunk in response.iter_bytes():
                raw.extend(chunk)
                if len(raw)>2*1024*1024:raise UpstreamError('RSS 超过 2 MB 限制',permanent=True)
    return bytes(raw)

def scan_mounted(feed):
    """共享驱动由 OpenList 处理各供应商授权；只读取用户明确绑定的目录。"""
    cfg=feed['config']
    source=next((x for x in db.connectors('openlist') if str(x['id'])==cfg.get('source_account')),None)
    if not source or not cfg.get('source_path'):raise UpstreamError('此分享需在网盘连接中授权来源挂载，再指定来源账号与目录',permanent=True)
    root=cloud_path(cfg['source_path'],source['config']['root'])
    queue=cfg.get('scan_queue') or [{'path':root,'page':1}]
    cursor=queue.pop(0);path=cloud_path(cursor['path'],root)
    data=OpenList(source).list(path,cursor['page']);entries=data.get('content') or []
    for entry in entries:
        name=entry.get('name','')
        if not name or '/' in name or '\\' in name or name in ('.','..'):continue
        full=path.rstrip('/')+'/'+name
        if entry.get('is_dir'):
            if len(queue)<200:queue.append({'path':full,'page':1})
        elif Path(name).suffix.lower() in media.VIDEO:
            record_entry(feed,{'title':name,'size':int(entry.get('size') or 0)},
                         {'guid':full,'source_account':str(source['id']),'source_path':full,'source_name':full},entry_identity(feed,full))
    if cursor['page']*100<int(data.get('total',0)):queue.insert(0,{'path':path,'page':cursor['page']+1})
    with db.tx() as c:c.execute('UPDATE feeds SET config=config||%s WHERE id=%s',(Jsonb({'scan_queue':queue}),feed['id']))
    return 30 if queue else max(600,int(cfg.get('interval_seconds',21600)))

def driver_addition(row):
    saved=unseal(db.setting('cloud_storages','')).get('items',[])
    mounted=next((x for x in saved if x.get('mount_path')==row['config'].get('root')),None)
    if not mounted:raise UpstreamError('找不到对应网盘的加密授权快照',permanent=True)
    return json.loads(mounted.get('addition') or '{}')

class Share115:
    def __init__(self,row,priority=False):
        self.row=row
        self.priority=priority
        self.addition=driver_addition(row)
        self.cookie=self.addition.get('cookie','')
        if row['config'].get('driver')!='115 Cloud' or not self.cookie:raise UpstreamError('115 分享转存需要已授权的 115 Cloud 账号',permanent=True)

    def request(self,method,path,**kwargs):
        before_send=kwargs.pop('before_send',None)
        host='https://proapi.115.com' if path=='/android/2.0/share/receive' else 'https://115cdn.com' if path.startswith('/webapi/share/snap') else 'https://webapi.115.com'
        endpoint(host)
        from .network_pool import provider_client
        from .mirror_runtime import urgent
        pressure=urgent.get()
        # Interactive copies cannot inherit the bulk control-plane 40-second
        # read timeout. Only a GET can be automatically retried after this
        # short timeout; POST uncertainty must retain its existing receipt.
        if pressure:kwargs.setdefault('timeout',httpx.Timeout(6,connect=3,write=6,pool=2))
        with account_slot(self.row,'link' if self.priority else 'api'),provider_client() as client:
            if before_send:before_send()
            try:r=client.request(method,host+path,headers={'Cookie':self.cookie,'User-Agent':'Mozilla/5.0','Referer':'https://115.com/'},**kwargs)
            except httpx.HTTPError as e:
                if pressure and method.upper()=='GET':raise Deferred('115查询短时超时，保留副本进度并快速重试',retry_after=2) from e
                raise UpstreamError('115 分享连接失败（'+type(e).__name__+'）',retry_after=2 if pressure else 60) from e
            if r.status_code==429:raise UpstreamError('115 分享接口限流，等待退避',429,600)
            if r.status_code!=200:raise UpstreamError('115 分享接口暂不可用',r.status_code,600)
            try:data=r.json()
            except ValueError as e:raise UpstreamError('115 返回验证页面，请在账号页处理授权',permanent=True) from e
            if data.get('state') is not True:
                code=int(data.get('errno') or data.get('errNo') or data.get('code') or 0)
                if code==990001:
                    from .adapters import CloudAuthorizationExpired
                    raise CloudAuthorizationExpired()
                if code in (20018,31001) and path=='/files/get_info':
                    from .adapters import CloudObjectMissing
                    raise CloudObjectMissing()
                raise UpstreamError('115 拒绝分享操作，请检查提取码、分享有效期或账号验证',code,600,code in (99,401,403,990009,4100008))
            return data

    def scan(self,url,cid='0',offset=0):
        u=urlsplit(url);code=u.path.rstrip('/').rsplit('/',1)[-1]
        if not re.fullmatch(r'[A-Za-z0-9]{5,30}',code):raise UpstreamError('115 分享编号无效',permanent=True)
        password=(parse_qs(u.query).get('password') or parse_qs(u.query).get('receive_code') or [''])[0]
        # Different missing episodes may refer to the same collection. Reuse a
        # short encrypted page snapshot, scoped to the receiving account and
        # exact share credentials. Transfer and range filtering remain per-file.
        key=digest('share-page:'+str(self.row['id'])+'\0'+code+'\0'+password+'\0'+str(cid)+'\0'+str(offset))
        with db.tx() as c:cached=c.execute('SELECT value FROM source_search_cache WHERE key=%s AND expires_at>now()',(key,)).fetchone()
        if cached:data=unseal(cached['value'])
        else:
            data=self.request('GET','/webapi/share/snap',params={'share_code':code,'receive_code':password,'cid':cid,'limit':100,'offset':offset,'format':'json'})['data']
            if not isinstance(data,dict) or not isinstance(data.get('list'),list):raise UpstreamError('分享目录快照无效，未缓存')
            with db.tx() as c:c.execute("INSERT INTO source_search_cache(key,value,expires_at) VALUES(%s,%s,now()+interval '5 minutes') ON CONFLICT(key) DO UPDATE SET value=excluded.value,expires_at=excluded.expires_at",(key,seal(data)))
        return data,{'share_code':code,'receive_code':password}

    def destination(self,feed):
        cfg=feed['config'];root=str(self.addition.get('root_folder_id') or '0')
        if cfg.get('destination_path'):
            target=cloud_path(cfg['destination_path'],self.row['config']['root'])
            relative=posixpath.relpath(target,self.row['config']['root'])
            parts=[] if relative=='.' else relative.split('/')
            if len(parts)>10:raise UpstreamError('目标目录层级超过10层，请选择更上层目录',permanent=True)
            cid=root
            for index,name in enumerate(parts):
                found=None;complete=False
                for offset in range(0,500,100):
                    listing=self.request('GET','/files',params={'aid':1,'cid':cid,'limit':100,'offset':offset,'show_dir':1,'format':'json'})
                    children=listing.get('data') or []
                    found=next((x for x in children if x.get('n')==name and not x.get('fid')),None)
                    if found or len(children)<100:complete=True;break
                if not complete:raise UpstreamError('目标目录分页超过安全预算，请选择更上层目录',permanent=True)
                if not found:
                    if parts!=['Inbox']:raise UpstreamError('选择的保存目录已不存在，请重新选择；未自动创建其他目录',permanent=True)
                    created=self.request('POST','/files/add',data={'pid':cid,'cname':name})
                    found={'cid':created.get('cid') or (created.get('data') or {}).get('cid')}
                cid=str(found.get('cid',''))
                if not cid.isdigit():raise UpstreamError('目标目录身份未确认，未转存',permanent=True)
            with db.tx() as c:c.execute('UPDATE feeds SET config=config||%s WHERE id=%s',(Jsonb({'target_cid':cid,'target_path':target}),feed['id']))
            return cid,target
        name='见微订阅-'+safe_name(feed['name'])
        if cfg.get('collection_only'):name+='-'+str(feed['id'])[:8]
        if cfg.get('target_cid'):return str(cfg['target_cid']),cfg.get('target_path') or self.row['config']['root']+'/'+name
        found=None
        for offset in range(0,1000,100):
            data=self.request('GET','/files',params={'aid':1,'cid':root,'limit':100,'offset':offset,'show_dir':1,'format':'json'})
            entries=data.get('data') or []
            found=next((x for x in entries if x.get('n')==name and not x.get('fid')),None)
            if found or len(entries)<100:break
        if found:cid=str(found['cid'])
        else:
            data=self.request('POST','/files/add',data={'pid':root,'cname':name})
            cid=str(data.get('cid') or (data.get('data') or {}).get('cid') or '')
        if not cid.isdigit():raise UpstreamError('115 没有确认目标目录，未执行转存')
        target=self.row['config']['root'].rstrip('/')+'/'+name
        with db.tx() as c:c.execute('UPDATE feeds SET config=config||%s WHERE id=%s',(Jsonb({'target_cid':cid,'target_path':target}),feed['id']))
        return cid,target

    def receive(self,link,file_id,cid,before_send=None):
        if not str(file_id).isdigit() or not str(cid).isdigit():raise ValueError('目录或文件编号无效')
        return self.request('POST','/share/receive',before_send=before_send,data={**link,'file_id':str(file_id),'cid':str(cid),'is_check':0})

    def receive_app(self,link,file_id,cid,before_send=None):
        if not str(file_id).isdigit() or not str(cid).isdigit():raise ValueError('目录或文件编号无效')
        # Same authorized cookie and documented 115 app receive payload. The
        # endpoint is fixed, never supplied by a user or by the share page.
        return self.request('POST','/android/2.0/share/receive',before_send=before_send,data={**link,'file_id':str(file_id),'cid':str(cid),'is_check':0})

def record_entry(feed,entry,secret,identity=None):
    fingerprint=digest(str(secret.get('fid') or secret.get('guid') or entry.get('url'))+'\0'+str(entry.get('size',0)))
    with db.tx() as c:
        return c.execute("INSERT INTO feed_entries(id,feed_id,fingerprint,title,secret,size,identity,manual_run) VALUES(%s,%s,%s,%s,%s,%s,%s,%s) ON CONFLICT(feed_id,fingerprint) DO NOTHING RETURNING id",(uuid.uuid4(),feed['id'],fingerprint,entry['title'][:500],seal(secret),int(entry.get('size',0)),Jsonb(identity or {}),bool(feed.get('manual_requested')))).fetchone()

def entry_identity(feed,title):
    if feed['kind']=='rss':
        from .rss_rules import match
        return match(feed,title)
    identity=dict(feed['config'].get('identity') or {})
    if not identity:identity=__import__('orchestrator.indexer',fromlist=['infer_identity']).infer_identity(title) or {}
    # A collection share title may contain a sample S01E01 filename. The
    # actual leaf wins; otherwise every child can be mistaken for that sample.
    leaf=posixpath.basename(title.replace('\\','/'))
    if identity.get('season'):
        for parent in title.replace('\\','/').split('/')[:-1]:
            parent_season=media.release_scope(parent).get('season')
            if parent_season is not None and int(parent_season)!=int(identity['season']):return {}
    ep=media.episode_number(leaf)
    if not ep and identity.get('media_type')=='tv' and identity.get('season'):
        from .naming import parse
        parsed=parse('/'+safe_name(feed.get('name') or '已绑定剧集')+'/Season %02d/'%int(identity['season'])+leaf)
        if parsed.get('episode'):ep=(int(identity['season']),int(parsed['episode']))
    if not identity and ep and feed['kind']=='rss':
        with db.tx() as c:subscriptions=c.execute('SELECT title,identity FROM subscriptions WHERE enabled LIMIT 200').fetchall()
        matched=[]
        for sub in subscriptions:
            ident=sub['identity'];cached=config.ROOT/'metadata'/digest(media.asset_key(ident))/'metadata.json'
            data=json.loads(cached.read_text(encoding='utf-8')) if cached.is_file() else {}
            if media.matches({'title':title},ident,[sub['title'],data.get('_title',''),*data.get('_aliases',[])]):matched.append(ident)
        if len(matched)==1:identity=dict(matched[0])
    if ep and identity:
        bound=feed['config'].get('identity') or {}
        if bound.get('season') and int(bound['season'])!=ep[0]:return {}
        if bound.get('episode_start') and ep[1]<int(bound['episode_start']) or bound.get('episode_end') and ep[1]>int(bound['episode_end']):return {}
        identity={k:v for k,v in identity.items() if k not in ('episode_start','episode_end')}
        identity.update(media_type='tv',season=ep[0],episode=ep[1])
    elif feed['config'].get('collection_only'):
        return {}
    return identity

def scan(feed):
    secret=unseal(feed['secret']);cfg=feed['config']
    if feed['kind']=='rss':
        groups={}
        filtered=0
        for entry in parse_rss(fetch_rss(secret['url'])):
            ident=entry_identity(feed,entry['title'])
            if not ident:filtered+=1;continue
            key=media.asset_key(ident) if ident else entry['guid']
            groups.setdefault(key,[]).append((entry,ident))
        desired=cfg.get('quality','2160p')
        for choices in groups.values():
            choices.sort(key=lambda p:(media.quality(p[0]['title'])['resolution']==desired,media.resolution_rank(media.quality(p[0]['title'])['resolution'])),reverse=True)
            for index,(entry,ident) in enumerate(choices):
                saved=record_entry(feed,entry,{'url':entry['url'],'guid':entry['guid']},ident)
                if index and saved and ident:
                    with db.tx() as c:c.execute("UPDATE feed_entries SET state='skipped',error='同集已优先选择更合适的清晰度版本' WHERE id=%s",(saved['id'],))
        with db.tx() as c:c.execute('UPDATE feeds SET config=config||%s WHERE id=%s',(Jsonb({'last_filtered':filtered,'last_matched':sum(len(x) for x in groups.values())}),feed['id']))
        return max(600,int(cfg.get('interval_seconds',900)))
    row=next((x for x in db.connectors('openlist') if str(x['id'])==cfg.get('target_account')),None)
    if not row:raise UpstreamError('请先选择已授权的目标网盘账号',permanent=True)
    if feed['provider']!='115' or cfg.get('source_account'):return scan_mounted(feed)
    provider=Share115(row)
    queue=cfg.get('scan_queue') or [{'cid':'0','offset':0}]
    cursor=queue.pop(0)
    data,link=provider.scan(secret['url'],cursor['cid'],cursor['offset'])
    entries=data.get('list')
    if not isinstance(entries,list):raise UpstreamError('115 没有返回有效分享目录快照')
    for entry in entries:
        if entry.get('fid'):
            if Path(entry.get('n','')).suffix.lower() in media.VIDEO:
                title=entry['n'];size=int(entry.get('s') or 0)
                display=posixpath.join(cursor.get('path',''),title)
                share_title=(data.get('shareinfo') or {}).get('share_title','')
                if not cursor.get('path') and share_title and Path(share_title).suffix.lower() not in media.VIDEO:display=posixpath.join(share_title,display)
                ident=entry_identity(feed,display)
                # A single-episode task can select from a large share, without
                # queuing other episodes for recognition or transfer.
                if cfg.get('collection_only') and not ident.get('episode'):continue
                record_entry(feed,{'title':title,'size':size},{'fid':str(entry['fid']),'source_name':display,'source_hash':entry.get('sha1') or entry.get('sha') or '',**link},ident)
        elif str(entry.get('cid','')).isdigit() and len(queue)<200:
            queue.append({'cid':str(entry['cid']),'offset':0,'path':posixpath.join(cursor.get('path',''),entry.get('n',''))})
    if cursor['offset']+len(entries)<int(data.get('count',0)) and entries:queue.insert(0,{'cid':cursor['cid'],'offset':cursor['offset']+len(entries),'path':cursor.get('path','')})
    with db.tx() as c:c.execute('UPDATE feeds SET config=config||%s WHERE id=%s',(Jsonb({'scan_queue':queue}),feed['id']))
    return 30 if queue else max(600,int(cfg.get('interval_seconds',21600)))

def transfer_entry(entry):
    cfg=entry['config']
    if entry['kind']=='share' and cfg.get('collection_only'):
        source_name=unseal(entry['secret']).get('source_name') or entry['title']
        permitted=entry_identity({'kind':'share','config':cfg,'name':entry['feed_name']},source_name)
        if not permitted or not permitted.get('episode'):
            with db.tx() as c:c.execute("UPDATE feed_entries SET state='filtered',error='不符合指定季集范围；未匹配资料、未转存' WHERE id=%s",(entry['id'],))
            return True
    if entry['kind']=='share' and cfg.get('auto_recognize') and not entry['identity'].get('media_id'):
        from .share_intake import resolve_entry
        identity,reason=resolve_entry(entry)
        if not identity:
            with db.tx() as c:c.execute("UPDATE feed_entries SET state='review',error=%s WHERE id=%s",(reason,entry['id']))
            return True
        entry['identity']=identity
        with db.tx() as c:c.execute('UPDATE feed_entries SET identity=%s,display_title=%s WHERE id=%s',(Jsonb(identity),entry.get('display_title') or '',entry['id']))
    if entry['kind']=='share' and cfg.get('collection_only'):
        source_name=unseal(entry['secret']).get('source_name') or entry['title']
        permitted=entry_identity({'kind':'share','config':cfg,'name':entry['feed_name']},source_name)
        if not permitted or not permitted.get('episode'):
            with db.tx() as c:c.execute("UPDATE feed_entries SET state='review',error='合集范围或季集无法确认，未自动转存；请手动指定或修正订阅' WHERE id=%s",(entry['id'],))
            return True
        if permitted!=entry['identity']:
            with db.tx() as c:c.execute('UPDATE feed_entries SET identity=%s WHERE id=%s',(Jsonb(permitted),entry['id']))
            entry['identity']=permitted
    if entry['kind']=='rss':
        from .rss_rules import match,same_identity
        permitted=match({'kind':'rss','config':cfg},entry['title'])
        if not permitted or not same_identity(permitted,entry['identity']):
            with db.tx() as c:c.execute("UPDATE feed_entries SET state='filtered',error='不符合本地追新白名单或季集范围' WHERE id=%s",(entry['id'],))
            return True
        secret=unseal(entry['secret'])
        info=identify(secret['url'])
        if info['kind']=='share':
            fid=uuid.uuid5(entry['feed_id'],entry['fingerprint'])
            with db.tx() as c:
                c.execute('INSERT INTO feeds(id,name,kind,provider,secret,config,enabled) VALUES(%s,%s,%s,%s,%s,%s,true) ON CONFLICT DO NOTHING',(fid,entry['title'][:100],info['kind'],info['provider'],seal({'url':secret['url']}),Jsonb(cfg|{'identity':entry['identity']})))
                c.execute("UPDATE feed_entries SET state='delegated' WHERE id=%s",(entry['id'],))
            return True
        if not entry['identity'].get('media_id'):
            with db.tx() as c:c.execute("UPDATE feed_entries SET state='review',error='请确认资料编号后执行' WHERE id=%s",(entry['id'],))
            return True
        from . import sources
        own=sources.catalog().get(str(entry['feed_id']))
        if not own or not sources.eligible(own,cfg,sources.catalog()):raise UpstreamError('RSS 对应下载来源已暂停、分享率不足或不在允许范围；保留候选等待调整',retry_after=1800)
        policy={k:cfg[k] for k in ('primary_account','secondary_accounts','max_size_gb','quality','upgrade_quality','source_mode','site_ids') if k in cfg}
        policy.update(mode=cfg.get('mode','upload_then_delete'))
        if cfg.get('target_account'):policy['account_ids']=[cfg['target_account']]
        # A broad RSS feed follows only explicitly subscribed identities; unknown
        # releases stay in review instead of downloading everything in the feed.
        if cfg.get('upgrade_quality'):
            with db.tx() as c:prior=c.execute('SELECT labels FROM resources WHERE asset_key=%s AND available AND verified_at IS NOT NULL',(media.asset_key(entry['identity']),)).fetchall()
            actual=media.resolution_rank(media.quality(entry['title'])['resolution'])
            if prior and actual>max(media.resolution_rank(r['labels'].get('resolution','unknown')) for r in prior):policy['upgrade']=True
        job=workflow.create_job(entry.get('display_title') or entry['title'],entry['identity'],policy)
        candidate={'id':entry['fingerprint'],'title':entry['title'],'source':str(entry['feed_id']),'url_secret':seal({'url':secret['url']}),'size':entry['size'],'seeders':1,'rss':True}
        with db.tx() as c:
            if job['state']=='searching':
                patch={'manual_run':bool(entry['manual_run'])}
                if entry['manual_run']:patch['selected_candidate']=candidate
                c.execute('UPDATE jobs SET context=context||%s,next_run=now() WHERE id=%s',(Jsonb(patch),job['id']))
            c.execute("UPDATE feed_entries SET state='importing',job_id=%s WHERE id=%s",(job['id'],entry['id']))
        return True
    row=next((x for x in db.connectors('openlist') if str(x['id'])==cfg.get('target_account')),None)
    if not row:raise UpstreamError('目标网盘账号尚未启用',retry_after=3600)
    if cfg.get('automatic_intake') and entry['state']=='pending':
        from . import subscription_plan
        with db.tx() as c:
            existing=subscription_plan.mapped_versions(c,entry['identity'])
            if subscription_plan.sufficient(existing,dict(cfg,upgrade_quality=True)):
                c.execute("UPDATE feed_entries SET state='completed',error='相同季集已有已核实且满足画质的映射，跳过重复转存' WHERE id=%s",(entry['id'],))
                return True
    if entry['size']<=0 or entry['size']>float(cfg.get('max_size_gb',1000))*1024**3:
        with db.tx() as c:c.execute("UPDATE feed_entries SET state='review' WHERE id=%s",(entry['id'],))
        return True
    secret=unseal(entry['secret'])
    mounted=bool(secret.get('source_path'))
    provider=None if mounted else Share115(row)
    if mounted:
        target=cloud_path(cfg.get('destination_path') or row['config']['root'].rstrip('/')+'/见微订阅-'+safe_name(entry['feed_name']),row['config']['root'])
    else:cid,target=provider.destination({'id':entry['feed_id'],'name':entry['feed_name'],'config':cfg})
    remote=target+'/'+entry['title']
    drive=OpenList(row)
    try:info=drive.stat(remote)
    except UpstreamError as e:
        if e.permanent or e.status!=404:raise
        info={}
    if not info and entry['state']=='transferring' and cfg.get('share_intake'):
        # Native cloud writes occur outside OpenList. Refresh only this changed
        # directory, coalesced across files, so its cached miss cannot delay import.
        key='share-target-refresh:'+digest(str(row['id'])+'\0'+target)
        with db.tx() as c:
            refresh=c.execute("""INSERT INTO operation_leases(key,owner,expires_at) VALUES(%s,'share',now()+interval '60 seconds')
              ON CONFLICT(key) DO UPDATE SET expires_at=excluded.expires_at WHERE operation_leases.expires_at<now() RETURNING key""",(key,)).fetchone()
        if refresh:
            drive.call('list',{'path':drive.path(target),'password':drive.secret.get('path_password',''),'page':1,'per_page':100,'refresh':True})
            try:info=drive.stat(remote)
            except UpstreamError as e:
                if e.permanent or e.status!=404:raise
    if cfg.get('share_intake') and info and entry['state']=='pending':
        # A same-size basename is not proof of equal content. Never overwrite
        # an unrelated pre-existing file or silently map it to this identity.
        from .reconcile import fingerprint
        _,sha=fingerprint(info)
        if not secret.get('source_hash') or sha.lower()!=secret['source_hash'].lower():
            with db.tx() as c:c.execute("UPDATE feed_entries SET state='review',error='保存目录已有同名文件，无法核实为相同内容；请换目录或手动关联已有资源' WHERE id=%s",(entry['id'],))
            return True
    if not info:
        if entry['state']=='transferring' and entry.get('transfer_started_at'):
            from datetime import datetime,timezone
            if (datetime.now(timezone.utc)-entry['transfer_started_at']).total_seconds()>7200:raise UpstreamError('转存两小时后仍未确认目标文件，请检查来源或网盘任务后手动重试',permanent=True)
        if entry['state']=='pending':
            def intent():
                with db.tx() as c:c.execute("UPDATE feed_entries SET state='transferring',transfer_started_at=now() WHERE id=%s",(entry['id'],))
            if mounted:
                source=next((x for x in db.connectors('openlist') if str(x['id'])==secret['source_account']),None)
                if not source:raise UpstreamError('来源挂载尚未启用',retry_after=3600)
                # fs/copy 需要同一 OpenList 实例和凭据，拒绝跨服务隐式授权。
                if source['config']['url'].rstrip('/')!=row['config']['url'].rstrip('/') or unseal(source['secret']).get('token')!=unseal(row['secret']).get('token'):
                    raise UpstreamError('跨盘转存需来源与目标位于同一个已授权 OpenList 实例',permanent=True)
                try:drive.stat(target)
                except UpstreamError as error:
                    if error.permanent or error.status!=404:raise
                    drive.call('mkdir',{'path':drive.path(target)})
                drive.call('copy',{'src_dir':posixpath.dirname(OpenList(source).path(secret['source_path'])),'dst_dir':drive.path(target),'names':[posixpath.basename(secret['source_path'])]},before_send=intent)
            else:
                # Commit intent before the non-idempotent cloud operation.
                # A timeout/crash resumes by checking the destination only.
                provider.receive({k:secret[k] for k in ('share_code','receive_code')},secret['fid'],cid,before_send=intent)
        return True
    if int(info.get('size',-1))!=entry['size']:raise UpstreamError('分享转存后大小不一致，未触发刮削入库',permanent=True)
    identity=entry['identity']
    job=None
    if identity.get('media_id') and cfg.get('auto_import'):
        policy={k:cfg[k] for k in ('primary_account','secondary_accounts','max_size_gb','quality','source_mode','site_ids') if k in cfg}
        policy['organize_cloud']=True
        resource_id=None
        if cfg.get('share_intake'):
            # A new account/version must not inherit a completed title-only job.
            resource_id=workflow.save_resource({'identity':identity},row['id'],remote,entry['size'])
            from .reconcile import fingerprint
            fid,sha=fingerprint(info)
            with db.tx() as c:c.execute("UPDATE resources SET provider_file_id=CASE WHEN %s<>'' THEN %s ELSE provider_file_id END,provider_hash=CASE WHEN %s<>'' THEN %s ELSE provider_hash END WHERE id=%s",(fid,fid,sha,sha,resource_id))
        job=workflow.create_job(entry.get('display_title') or entry['title'],identity,policy|{'mode':'cloud_direct'},**({'resource_id':resource_id,'hold_for_dispatch':True} if resource_id else {}))
        if job['state'] in ('searching','blocked'):
            title=entry.get('display_title') or entry['title'];meta=media.metadata(identity,title)
            context={'files':[{'name':media.entry_name(entry['title'],identity,title),'path':remote,'size':entry['size'],'connector_id':str(row['id'])}],'expected':sorted(media.expected_episodes(meta,identity)),'manual_run':bool(entry['manual_run']),'share_origin':True}
            with db.tx() as c:
                fresh=c.execute('SELECT * FROM jobs WHERE id=%s FOR UPDATE',(job['id'],)).fetchone()
                if fresh['state'] in ('searching','blocked') and not fresh.get('lease_owner') and not fresh['cancel_requested']:
                    c.execute("UPDATE jobs SET state='verifying',context=%s,attempt=0,last_error='',next_run=now() WHERE id=%s",(Jsonb(context),job['id']))
        if cfg.get('share_intake') and entry['manual_run']:
            with db.tx() as c:c.execute("UPDATE jobs SET context=(context-'automatic_origin')||%s,next_run=least(next_run,now()) WHERE id=%s AND state NOT IN ('completed','cancelled','failed') AND NOT cancel_requested",(Jsonb({'manual_run':True}),job['id']))
    with db.tx() as c:
        c.execute("UPDATE feed_entries SET state=%s,job_id=%s,secret=%s,transferred_at=now() WHERE id=%s",('importing' if job else 'transferred',job['id'] if job else None,seal(secret|{'remote_path':remote,'account':str(row['id'])}),entry['id']))
        db.audit('share_transfer','分享文件转存与大小校验完成'+('，已排队入库' if job else '，等待确认资料编号'),entry['id'],conn=c)
    return True

def transfer_one(manual_only=False):
    with db.tx() as c:
        entry=c.execute("SELECT e.*,f.config,f.secret AS feed_secret,f.name AS feed_name,f.provider,f.kind FROM feed_entries e JOIN feeds f ON f.id=e.feed_id WHERE f.config->>'deleted' IS DISTINCT FROM 'true' AND (f.config->>'automatic_intake' IS DISTINCT FROM 'true' OR EXISTS(SELECT 1 FROM jobs j WHERE j.id::text=f.config->>'intake_job_id' AND NOT j.cancel_requested AND j.state NOT IN ('failed','cancelled','blocked','completed'))) AND (e.manual_run OR (NOT %s AND (f.enabled OR f.config->>'automatic_intake'='true') AND f.config->>'auto_transfer'='true')) AND e.state IN ('pending','transferring') AND e.next_run<=now() AND (e.lease_until IS NULL OR e.lease_until<now()) ORDER BY e.next_run FOR UPDATE OF e SKIP LOCKED LIMIT 1",(manual_only,)).fetchone()
        if not entry:return False
        # Serialize daily reservation per feed; concurrent lanes must count
        # in-flight entries as well as completed transfers before admitting more.
        c.execute('SELECT pg_advisory_xact_lock(hashtextextended(%s,211))',(str(entry['feed_id']),))
        used=c.execute("SELECT coalesce(sum(size),0) AS n FROM feed_entries WHERE feed_id=%s AND id<>%s AND (transferred_at>=date_trunc('day',now()) OR (transferred_at IS NULL AND lease_until>now() AND state IN ('pending','transferring')))",(entry['feed_id'],entry['id'])).fetchone()['n']
        if used+entry['size']>float(entry['config'].get('daily_budget_gb',10000))*1024**3:
            c.execute("UPDATE feed_entries SET next_run=date_trunc('day',now())+interval '1 day',error='已达到订阅日转存容量预算' WHERE id=%s",(entry['id'],))
            return True
        c.execute("UPDATE feed_entries SET lease_until=now()+interval '3 minutes',error='' WHERE id=%s",(entry['id'],))
    stop=threading.Event()
    def heartbeat():
        while not stop.wait(30):
            with db.tx() as c:c.execute("UPDATE feed_entries SET lease_until=now()+interval '3 minutes' WHERE id=%s",(entry['id'],))
    thread=threading.Thread(target=heartbeat,daemon=True);thread.start()
    try:
        from .task_priority import operation
        with operation(entry['manual_run'] or (entry['config'].get('share_intake',False) and not entry['config'].get('automatic_intake'))):
            transfer_entry(entry)
        with db.tx() as c:c.execute("UPDATE feed_entries SET lease_until=NULL,next_run=now()+%s*interval '1 second' WHERE id=%s",(15 if entry['config'].get('share_intake') else 60,entry['id']))
    except Deferred as e:
        with db.tx() as c:c.execute("UPDATE feed_entries SET lease_until=NULL,next_run=now()+%s*interval '1 second',error=%s WHERE id=%s",(max(10,e.retry_after),e.safe_message,entry['id']))
    except Exception as e:
        delay=max(60,getattr(e,'retry_after',0),min(21600,60*2**min(entry['attempts']+1,8)))
        with db.tx() as c:
            c.execute("UPDATE feed_entries SET lease_until=NULL,next_run=now()+%s*interval '1 second',attempts=attempts+1,error=%s,state=CASE WHEN %s THEN 'review' ELSE state END WHERE id=%s",(delay,redacted_error(e),getattr(e,'permanent',False) or entry['attempts']>=9,entry['id']))
            if entry['attempts'] in (0,2,7):db.audit('transfer_error',redacted_error(e),entry['id'],conn=c)
    finally:
        stop.set();thread.join(timeout=1)
    return True

def one(manual_only=False):
    with db.tx() as c:
        feed=c.execute("SELECT * FROM feeds WHERE config->>'deleted' IS DISTINCT FROM 'true' AND (config->>'automatic_intake' IS DISTINCT FROM 'true' OR EXISTS(SELECT 1 FROM jobs j WHERE j.id::text=feeds.config->>'intake_job_id' AND NOT j.cancel_requested AND j.state NOT IN ('failed','cancelled','blocked','completed'))) AND (manual_requested OR ((enabled OR (config->>'automatic_intake'='true' AND config->>'intake_scan_complete' IS DISTINCT FROM 'true')) AND NOT %s)) AND next_run<=now() AND (lease_until IS NULL OR lease_until<now()) ORDER BY next_run FOR UPDATE SKIP LOCKED LIMIT 1",(manual_only,)).fetchone()
        if not feed:return False
        c.execute("UPDATE feeds SET lease_until=now()+interval '5 minutes',manual_requested=false WHERE id=%s",(feed['id'],))
    try:
        from .task_priority import operation
        with operation(feed['manual_requested'] or (feed['config'].get('share_intake',False) and not feed['config'].get('automatic_intake'))):
            delay=scan(feed)
        with db.tx() as c:
            updated=c.execute('SELECT config FROM feeds WHERE id=%s',(feed['id'],)).fetchone()
            more=bool(updated['config'].get('scan_queue')) and feed['manual_requested']
            if feed['config'].get('automatic_intake') and not updated['config'].get('scan_queue'):
                c.execute("UPDATE feeds SET config=config||'{\"intake_scan_complete\":true}'::jsonb WHERE id=%s",(feed['id'],))
            c.execute("UPDATE feeds SET next_run=now()+%s*interval '1 second',manual_requested=%s,lease_until=NULL,failures=0,last_error='',last_success=now() WHERE id=%s",(delay,more,feed['id']))
    except Deferred as e:
        with db.tx() as c:c.execute("UPDATE feeds SET lease_until=NULL,manual_requested=%s,next_run=now()+%s*interval '1 second',last_error=%s WHERE id=%s",(feed['manual_requested'],max(10,e.retry_after),e.safe_message,feed['id']))
    except Exception as e:
        delay=max(300,getattr(e,'retry_after',0),min(21600,60*2**min(feed['failures']+1,8)))
        with db.tx() as c:
            keep=bool(feed['manual_requested']) and not getattr(e,'permanent',False) and feed['failures']<9
            c.execute("UPDATE feeds SET next_run=now()+%s*interval '1 second',manual_requested=%s,lease_until=NULL,failures=failures+1,last_error=%s WHERE id=%s",(delay,keep,redacted_error(e),feed['id']))
            db.audit('feed_error',redacted_error(e),feed['id'],conn=c)
    return True

class Feed(BaseModel):
    name:str=Field(min_length=1,max_length=100)
    url:str=Field(default='',max_length=2048)
    enabled:bool=False
    config:dict=Field(default_factory=dict)

def install(app,admin):
    @app.post('/api/feeds/identify',dependencies=[Depends(admin)])
    def identify_feed(body:Feed):return identify(body.url)

    @app.get('/api/feeds',dependencies=[Depends(admin)])
    def feeds(kind:str=''):
        with db.tx() as c:return {'items':c.execute("SELECT id,name,kind,provider,config,enabled,next_run,last_success,last_error FROM feeds WHERE config->>'deleted' IS DISTINCT FROM 'true' AND (%s='' OR kind=%s) ORDER BY created_at DESC LIMIT 100",(kind,kind)).fetchall()}

    @app.put('/api/feeds/{fid}',dependencies=[Depends(admin)])
    def save_feed(fid:uuid.UUID,body:Feed):
        with db.tx() as c:old=c.execute('SELECT * FROM feeds WHERE id=%s',(fid,)).fetchone()
        url=body.url or (unseal(old['secret'])['url'] if old else '')
        info=identify(url);endpoint(url)
        cfg=body.config
        if cfg.get('collection_only'):
            ident=cfg.get('identity') or {}
            low=int(ident.get('episode_start') or 0);high=int(ident.get('episode_end') or 0)
            if info['kind']!='share' or ident.get('media_type')!='tv' or not ident.get('season') or not 1<=low<=high<=10000 or high-low>=2000:raise HTTPException(400,'网盘合集订阅需指定剧集身份、季数和起止集数，一次最多2000集')
        if not 600<=int(cfg.get('interval_seconds',3600))<=604800:raise HTTPException(400,'订阅间隔支持600–604800秒')
        if cfg.get('identity'):
            ident=cfg['identity']
            if not media.valid_identity(ident):raise HTTPException(400,'请填写有效的统一资料编号')
        if old and (url!=unseal(old['secret'])['url'] or any(cfg.get(k)!=old['config'].get(k) for k in ('source_path','target_account','collection_only'))):
            cfg.pop('scan_queue',None)
            cfg.pop('target_cid',None)
        if not 1<=float(cfg.get('max_size_gb',1000))<=10000 or not 1<=float(cfg.get('daily_budget_gb',10000))<=1000000:raise HTTPException(400,'单文件支持 1–10000 GB，每日支持 1–1000000 GB；实际仍受网盘与磁盘空间约束')
        from .operations import storage_policy
        cfg=storage_policy(cfg)
        if info['kind']=='rss':
            from .rss_rules import prepare
            cfg=prepare(cfg)
        if info['kind']=='share' and not cfg.get('target_account'):raise HTTPException(400,'请选择分享资源保存的目标网盘账号')
        with db.tx() as c:
            c.execute('INSERT INTO feeds(id,name,kind,provider,secret,config,enabled) VALUES(%s,%s,%s,%s,%s,%s,%s) ON CONFLICT(id) DO UPDATE SET name=excluded.name,kind=excluded.kind,provider=excluded.provider,secret=excluded.secret,config=excluded.config,enabled=excluded.enabled,next_run=now()',
                      (fid,body.name,info['kind'],info['provider'],seal({'url':url}),Jsonb(cfg),body.enabled))
            db.audit('feed_config','资源订阅已保存，分享口令或 RSS 凭据已加密',fid,conn=c)
            if info['kind']=='rss':
                prior=c.execute('SELECT config FROM connectors WHERE id=%s',(fid,)).fetchone()
                source_cfg=(prior['config'] if prior else {})|{'url':'https://'+info['host'],'interval_seconds':5,'concurrency':1,'subscription_only':True}
                if 'download_site_id' in cfg:source_cfg['download_site_id']=cfg['download_site_id']
                c.execute("INSERT INTO connectors(id,kind,name,enabled,config,secret) VALUES(%s,'rss',%s,%s,%s,%s) ON CONFLICT(id) DO UPDATE SET enabled=excluded.enabled,config=excluded.config,secret=excluded.secret",(fid,'RSS · '+body.name,body.enabled,Jsonb(source_cfg),seal({'feed_url':url})))
        return {'ok':True,**info}

    @app.post('/api/feeds/{fid}/check',dependencies=[Depends(admin)])
    def check(fid:uuid.UUID):
        with db.tx() as c:c.execute('UPDATE feeds SET next_run=now(),manual_requested=true WHERE id=%s',(fid,))
        return {'ok':True}

    @app.get('/api/feeds/entries/list',dependencies=[Depends(admin)])
    def entries(feed_id:uuid.UUID|None=None,page:int=1,q:str='',state:str='',kind:str=''):
        page=max(1,min(page,100000));where="(%s::uuid IS NULL OR feed_id=%s) AND e.title ILIKE %s AND (%s='' OR e.state=%s) AND f.config->>'deleted' IS DISTINCT FROM 'true' AND (%s='' OR f.kind=%s)";args=(feed_id,feed_id,'%'+q[:200]+'%',state,state,kind,kind)
        with db.tx() as c:
            rows=c.execute('SELECT e.id,e.feed_id,e.title,e.size,e.identity,e.state,e.job_id,e.error,f.name AS feed_name,j.state AS job_state,j.progress AS progress FROM feed_entries e JOIN feeds f ON f.id=e.feed_id LEFT JOIN jobs j ON j.id=e.job_id WHERE '+where+' ORDER BY e.created_at DESC LIMIT 30 OFFSET %s',args+((page-1)*30,)).fetchall()
            total=c.execute('SELECT count(*) AS n FROM feed_entries e JOIN feeds f ON f.id=e.feed_id WHERE '+where,args).fetchone()['n']
        return {'items':rows,'total':total,'page':page,'page_size':30}

    class EntryIdentity(BaseModel):
        identity:dict
        title:str=Field(default='',max_length=250)

    @app.post('/api/feeds/entries/{eid}/execute',dependencies=[Depends(admin)])
    def execute_entry(eid:uuid.UUID,body:EntryIdentity):
        identity=media.normalize_identity(body.identity)
        if not media.valid_identity(identity):raise HTTPException(400,'请指定有效的资料源编号')
        with db.tx() as c:entry=c.execute('SELECT * FROM feed_entries WHERE id=%s',(eid,)).fetchone()
        if not entry:raise HTTPException(404,'订阅条目不存在')
        secret=unseal(entry['secret'])
        if secret.get('remote_path'):
            job=workflow.create_job(body.title or entry['title'],identity,{'mode':'cloud_direct','upgrade':True})
            from .management import attach,Attach
            result=attach(job['id'],Attach(connector_id=uuid.UUID(secret['account']),path=secret['remote_path']))
            with db.tx() as c:c.execute("UPDATE feed_entries SET identity=%s,state='importing',job_id=%s WHERE id=%s",(Jsonb(identity),job['id'],eid))
            return result
        with db.tx() as c:c.execute("UPDATE feed_entries SET identity=%s,display_title=%s,state='pending',manual_run=true,next_run=now(),attempts=0,error='' WHERE id=%s",(Jsonb(identity),body.title,eid))
        return {'ok':True}
