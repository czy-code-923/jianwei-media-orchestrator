"""上游适配器：能力来自接口契约，连接成功不等于真实传输已验收。"""
import io
import json
import posixpath
import re
import time
import threading
import uuid
import xml.etree.ElementTree as ET
from contextlib import contextmanager
from urllib.parse import quote, urlsplit, urljoin

import httpx
from psycopg.types.json import Jsonb
from . import db
from .security import cloud_path, endpoint, unseal,EndpointUnavailable

class UpstreamError(RuntimeError):
    def __init__(self, message, status=0, retry_after=60, permanent=False):
        super().__init__(message)
        self.safe_message, self.status, self.retry_after, self.permanent = message, status, retry_after, permanent

class Deferred(UpstreamError):
    pass

class CloudAuthorizationExpired(UpstreamError):
    def __init__(self):super().__init__('115登录授权已过期，请在网盘账号更新扫码或Cookie授权；不会删除已有资源',status=401,retry_after=600,permanent=True)

class NeedsProxy(UpstreamError):
    requires_proxy=True
    def __init__(self,message):super().__init__(message,status=409)

class CloudObjectMissing(UpstreamError):
    def __init__(self):super().__init__('所选版本的网盘路径暂未找到；保留索引等待重新定位',status=404,retry_after=30)

class DirectFileDenied(UpstreamError):
    """A CDN denial for one file must not disable the whole cloud account."""
    def __init__(self,status=403):super().__init__('网盘拒绝此文件的原文件直链权限；请检查会员、文件权限或选择已验证副本',status=status,retry_after=60)

class ConfirmationRejected(RuntimeError):
    safe_message='管理员当前密码验证未通过或尝试过于频繁；同步密钥未被更改'

def torrent_payload_size(raw):
    """Validate payload size and torrent paths before handing data to qBittorrent."""
    if len(raw)>10*1024*1024:raise UpstreamError('种子元数据过大',permanent=True)
    pos=0;nodes=0
    def decode(depth=0):
        nonlocal pos,nodes
        nodes+=1
        if depth>30 or nodes>200000 or pos>=len(raw):raise ValueError()
        marker=raw[pos:pos+1]
        if marker==b'i':
            end=raw.index(b'e',pos);value=int(raw[pos+1:end]);pos=end+1;return value
        if marker in (b'l',b'd'):
            pos+=1;value=[] if marker==b'l' else {}
            while raw[pos:pos+1]!=b'e':
                item=decode(depth+1)
                if marker==b'l':value.append(item)
                else:
                    if not isinstance(item,bytes):raise ValueError()
                    value[item]=decode(depth+1)
            pos+=1;return value
        end=raw.index(b':',pos);length=int(raw[pos:end]);pos=end+1
        if length<0 or pos+length>len(raw):raise ValueError()
        value=raw[pos:pos+length];pos+=length;return value
    def safe(part):
        return isinstance(part,bytes) and part not in (b'',b'.',b'..') and not any(c in part for c in (b'/',b'\\',b':',b'\x00'))
    try:
        decoded=decode()
        if pos!=len(raw) or not isinstance(decoded,dict):raise ValueError()
        info=decoded[b'info']
        if not safe(info.get(b'name.utf-8') or info.get(b'name')):raise ValueError()
        if b'files' in info:
            total=0
            for entry in info[b'files']:
                if b'symlink path' in entry or b's' in entry.get(b'attr',b''):raise ValueError()
                path=entry.get(b'path.utf-8') or entry[b'path']
                if not path or not all(safe(x) for x in path):raise ValueError()
                size=entry[b'length']
                if not isinstance(size,int) or size<0:raise ValueError()
                total+=size
        else:total=info[b'length']
        if not isinstance(total,int) or total<=0:raise ValueError()
        return total
    except (ValueError,KeyError,TypeError,IndexError,OverflowError,AttributeError) as e:
        raise UpstreamError('种子元数据或文件路径无效；纯 v2 种子需提供兼容版本',permanent=True) from e

CAPABILITIES = {
 'rss': {'search': True,'torrent':True,'subscription':True},
 'mteam': {'search': True, 'torrent': True, 'instant_transfer': False},
 'torznab': {'search': True, 'torrent': True},
 'openlist': {'list': True, 'upload': True, 'copy': True, 'download_link': True,
              'delta': False, 'resumable_upload': False, 'instant_transfer': False},
 'qbittorrent': {'torrent': True, 'resume_download': True, 'seeding': True},
 'emby': {'index': True, 'targeted_refresh': True},
 'tmdb': {'metadata': True, 'language': 'zh-CN'},
 'tvdb': {'metadata': True, 'language': 'zho'},
 'musicbrainz': {'metadata': True, 'media_type': 'music'},
 'twilight': {'requests': True, 'events': True},
}

@contextmanager
def account_slot(row, scope='api'):
    from .task_priority import manual
    from .mirror_runtime import urgent
    from .probe_guard import active as probing
    foreground=(manual.get() or urgent.get()) and scope!='link'
    waiter=uuid.uuid4()
    if scope=='link':
        with db.tx() as c:
            c.execute('DELETE FROM account_waiters WHERE expires_at<now()')
            c.execute("INSERT INTO account_waiters VALUES(%s,%s,now()+interval '2 minutes')",(waiter,row['id']))
    elif foreground:
        with db.tx() as c:
            c.execute('DELETE FROM account_task_waiters WHERE expires_at<now()')
            c.execute("INSERT INTO account_task_waiters VALUES(%s,%s,now()+interval '2 minutes')",(waiter,row['id']))
    try:
        with _account_slot(row,scope,waiter if scope=='link' else None):yield
    finally:
        if scope=='link':
            with db.tx() as c:c.execute('DELETE FROM account_waiters WHERE id=%s',(waiter,))
        elif foreground:
            # Deferred returns control to a durable task queue. This call is
            # no longer waiting for an API slot; leaving its random waiter
            # behind makes repeated manual retries starve scans indefinitely.
            # A retry registers a fresh waiter, while real in-flight calls keep
            # their lease and playback always retains the highest priority.
            with db.tx() as c:c.execute('DELETE FROM account_task_waiters WHERE id=%s',(waiter,))

@contextmanager
def _account_slot(row, scope='api',waiter=None):
    from .task_priority import manual
    from .mirror_runtime import urgent
    from .probe_guard import active as probing
    from .scan_schedule import page_active,page_wait
    lease = uuid.uuid4()
    cfg = row['config']
    from .play_deadline import remaining,SlowResolution
    link_deadline=time.monotonic()+min(12,remaining() or 12) if scope=='link' else None
    urgent_deadline=time.monotonic()+6 if scope!='link' and urgent.get() else None
    page_deadline=time.monotonic()+page_wait(cfg) if scope=='api' and page_active.get() else None
    for trial in range(256 if scope=='link' or urgent_deadline or page_deadline else 4):
        if link_deadline is not None and time.monotonic()>=link_deadline:
            raise Deferred('账号并发已满，直链签发队列暂忙，请稍后重试',retry_after=2)
        if urgent_deadline is not None and time.monotonic()>=urgent_deadline:
            raise Deferred('播放分流等待已有账号请求完成，保留副本回执',retry_after=2)
        if page_deadline is not None and time.monotonic()>=page_deadline:
            raise Deferred('本次目录页等待已有请求完成，保留分页稍后重试',retry_after=10)
        wait=0
        with db.tx() as c:
            live = c.execute('SELECT * FROM connectors WHERE id=%s FOR UPDATE', (row['id'],)).fetchone()
            if not live or not live['enabled']:
                raise UpstreamError('账号未启用', permanent=True)
            flags = c.execute('SELECT extract(epoch FROM (%s-now())) AS delay, now()<%s AS open', (live['next_allowed'], live['circuit_until'])).fetchone()
            if flags['open']:
                raise Deferred('账号正在熔断，等待恢复或重新测试', retry_after=120)
            if scope!='link' and c.execute('SELECT 1 FROM playback_demands WHERE connector_id=%s AND expires_at>now() LIMIT 1',(row['id'],)).fetchone():
                raise Deferred('前台播放正在申请槽位，后台请求稍后继续',retry_after=2 if urgent.get() else 10)
            if scope!='link' and c.execute('SELECT 1 FROM account_waiters WHERE connector_id=%s AND expires_at>now() LIMIT 1',(row['id'],)).fetchone():
                raise Deferred('播放直链正在排队，后台扫描与传输稍后继续',retry_after=2 if urgent.get() else 10)
            if scope!='link' and c.execute("SELECT 1 FROM account_leases WHERE connector_id=%s AND scope='link' AND expires_at>now() LIMIT 1",(row['id'],)).fetchone():
                raise Deferred('播放直链正在签发，后台扫描与传输稍后继续',retry_after=2 if urgent.get() else 10)
            if scope!='link' and not urgent.get() and c.execute("SELECT 1 FROM account_leases WHERE connector_id=%s AND scope='mirror-priority' AND expires_at>now() LIMIT 1",(row['id'],)).fetchone():
                raise Deferred('播放分流正在准备本账号副本，整理与传输稍后继续',retry_after=3)
            if scope!='link' and not urgent.get() and not probing.get() and not page_active.get() and c.execute("SELECT 1 FROM account_leases WHERE connector_id=%s AND scope='scan-priority' AND expires_at>now() LIMIT 1",(row['id'],)).fetchone():
                raise Deferred('目录分页正在公平执行，整理任务稍后自动继续',retry_after=3)
            if scope!='link' and not manual.get() and not urgent.get() and not probing.get() and not page_active.get() and c.execute('SELECT 1 FROM account_task_waiters WHERE connector_id=%s AND expires_at>now() LIMIT 1',(row['id'],)).fetchone():
                raise Deferred('手动订阅或路径核对优先，自动化任务稍后继续',retry_after=10)
            wait=max(0,float(flags['delay']))
            if scope=='link' and waiter:
                first=c.execute('SELECT id FROM account_waiters WHERE connector_id=%s AND expires_at>now() ORDER BY expires_at,id LIMIT 1',(row['id'],)).fetchone()
                if first and first['id']!=waiter:wait=max(wait,.15)
            if wait>30:
                raise Deferred('账号正在限速退避',retry_after=int(wait)+1)
            if wait<=0:
                scopes=['upload'] if scope=='upload' else ['api','link']
                active = c.execute('SELECT count(*) AS n FROM account_leases WHERE connector_id=%s AND scope=ANY(%s) AND expires_at>now()', (row['id'],scopes)).fetchone()['n']
                limit=int(cfg.get('transfer_concurrency',1)) if scope=='upload' else int(cfg.get('concurrency',1))
                if active >= limit:
                    from .mirror_runtime import active as copying
                    if scope!='link' and not urgent.get() and page_deadline is None:raise Deferred('账号并发已满', retry_after=3 if copying.get() else 20)
                    # A short background request already in flight cannot be
                    # interrupted. Keep our foreground waiter and briefly wait
                    # for it; never exceed the API concurrency or play deadline.
                    wait=.2
                else:
                    c.execute("INSERT INTO account_leases(id,connector_id,scope,expires_at) VALUES(%s,%s,%s,now()+interval '3 minutes')", (lease, row['id'], scope))
                    local=row.get('kind') in ('emby','qbittorrent') and cfg.get('allow_private') and urlsplit(cfg.get('url','')).hostname in ('emby','emby-cloud-emby-1','downloader','jianwei-media-downloader-1','127.0.0.1','localhost')
                    spacing=.05 if local else max(1,int(cfg.get('interval_seconds',5)))
                    c.execute("UPDATE connectors SET next_allowed=now()+%s*interval '1 second' WHERE id=%s", (spacing,row['id']))
                    if waiter:c.execute('DELETE FROM account_waiters WHERE id=%s',(waiter,))
                    break
        left=remaining()
        if left is not None and wait+.1>=left:raise SlowResolution()
        if urgent_deadline is not None and wait+.05>max(0,urgent_deadline-time.monotonic()):
            raise Deferred('播放分流遵守账号间隔，保留副本回执后继续',retry_after=max(2,int(wait)+1))
        if page_deadline is not None and wait+.05>max(0,page_deadline-time.monotonic()):
            raise Deferred('目录分页遵守账号间隔，保留分页稍后重试',retry_after=max(10,int(wait)+1))
        time.sleep(wait+0.05)
    else:
        # A playback-pressure native copy must not sleep thirty seconds after
        # losing a few short pacing races. Retry locally after two seconds;
        # actual provider calls still require the same account lease/spacing.
        raise Deferred('账号并发已满，等待后仍繁忙' if scope=='link' else '账号限速队列繁忙',retry_after=2 if scope=='link' or urgent.get() else 30)
    started = time.monotonic()
    stopped=threading.Event()
    def heartbeat():
        while not stopped.wait(40):
            try:
                with db.tx() as c:c.execute("UPDATE account_leases SET expires_at=now()+interval '3 minutes' WHERE id=%s",(lease,))
            except Exception:
                pass
    keeper=threading.Thread(target=heartbeat,daemon=True);keeper.start()
    try:
        yield
    except Deferred:
        raise
    except UpstreamError as e:
        if isinstance(e,(CloudObjectMissing,DirectFileDenied)):
            # One removed or restricted file is not an account authentication
            # failure and must not take all other media out of service.
            raise
        if e.status==404 and row.get('kind') in ('tmdb','tvdb','bangumi','tvmaze','openlibrary','musicbrainz'):
            # A removed search result or absent season is not an account fault.
            # Do not let a few missing titles disable all metadata requests.
            db.audit('metadata_missing','资料源条目不存在，跳过此候选；账号未熔断',row['id'],{'status':404})
            raise
        with db.tx() as c:
            health={'status': e.status, 'message': e.safe_message}
            if isinstance(e,CloudAuthorizationExpired):health.update(ok=False,authorization_required=True)
            c.execute("UPDATE connectors SET failures=failures+1, circuit_until=CASE WHEN %s THEN now()+interval '365 days' WHEN failures>=2 OR %s=429 THEN now()+%s*interval '1 second' ELSE circuit_until END,health=health||%s WHERE id=%s",
                      (e.permanent and e.status in (401,403), e.status, min(86400, max(60, e.retry_after)), Jsonb(health), row['id']))
        db.audit('upstream', e.safe_message, row['id'], {'status': e.status})
        raise
    else:
        with db.tx() as c:
            metric='last_transfer_ms' if scope=='upload' else 'latency_ms'
            c.execute('UPDATE connectors SET failures=0,circuit_until=NULL,health=health||%s WHERE id=%s',
                      (Jsonb({'ok': True, 'authorization_required':False, 'status':200, 'message':'', metric: round((time.monotonic()-started)*1000)}), row['id']))
    finally:
        stopped.set();keeper.join(timeout=1)
        with db.tx() as c:
            c.execute('DELETE FROM account_leases WHERE id=%s', (lease,))

class Adapter:
    def __init__(self, row):
        self.row, self.cfg, self.secret = row, row['config'], unseal(row['secret'])
        try:self.base = endpoint(self.cfg['url'], bool(self.cfg.get('allow_private')))
        except EndpointUnavailable as error:raise Deferred(error.safe_message,retry_after=30) from None
        self.host = urlsplit(self.base).hostname

    def request(self, method, path, **kwargs):
        before_send=kwargs.pop('before_send',None)
        priority=kwargs.pop('playback_priority',False)
        confirmation=kwargs.pop('credential_confirmation',False)
        url = path if path.startswith(('https://', 'http://')) else self.base + path
        try:endpoint(url, bool(self.cfg.get('allow_private')), {self.host})
        except EndpointUnavailable as error:raise Deferred(error.safe_message,retry_after=30) from None
        uploading=method.upper()=='PUT' and '/api/fs/put' in url
        with account_slot(self.row,'upload' if uploading else 'link' if priority else 'api'), httpx.Client(timeout=httpx.Timeout(45, read=900 if uploading else 30,write=900 if uploading else 45), follow_redirects=False, trust_env=False) as client:
            try:
                from .play_deadline import timeout
                bounded=timeout()
                if bounded is not None:kwargs['timeout']=bounded
                if before_send:before_send()
                r = client.request(method, url, **kwargs)
            except httpx.HTTPError as e:
                from .play_deadline import remaining,SlowResolution
                if remaining() is not None:raise SlowResolution() from None
                kind=type(e).__name__
                raise UpstreamError('上游传输暂未完成（'+kind+'）' if uploading else '上游连接失败（'+kind+'）') from e
            if r.status_code >= 400:
                if confirmation and self.row['kind']=='twilight' and path in ('/api/v2/integrations/media-worker/renew','/api/v2/integrations/media-playback-policy') and r.status_code in (403,429):
                    # Password typos do not invalidate an otherwise valid worker
                    # credential or open the connector's authorization circuit.
                    raise ConfirmationRejected()
                delay = r.headers.get('Retry-After', '120')
                if r.status_code==409:
                    raise UpstreamError('远端状态冲突，等待重新对账',409,60)
                raise UpstreamError('上游拒绝请求，请检查账号权限或稍后重试', r.status_code,
                                    int(delay) if delay.isdigit() else 120, r.status_code in (401, 403))
            if 300 <= r.status_code < 400:
                raise UpstreamError('上游返回重定向，请配置最终接口地址', r.status_code, permanent=True)
            return r

    def json(self, method, path, **kwargs):
        try:
            return self.request(method, path, **kwargs).json()
        except ValueError as e:
            raise UpstreamError('上游返回非 JSON 数据，请检查接口地址') from e

    def download_torrent(self,url):
        # Download links may legitimately redirect to a CDN. No account headers
        # or cookies are copied from API calls; validate every hop and bound data.
        with httpx.Client(timeout=30,follow_redirects=False,trust_env=False) as client:
            for hop in range(4):
                host=urlsplit(url).hostname
                private=bool(self.cfg.get('allow_private')) and host==self.host
                endpoint(url,private)
                if urlsplit(url).scheme!='https' and not private:
                    raise UpstreamError('种子下载仅允许 HTTPS 或已授权的内网索引器',permanent=True)
                with account_slot(self.row),client.stream('GET',url,headers={'User-Agent':'Jianwei-Media-Orchestrator'}) as response:
                    if response.status_code in (301,302,303,307,308):
                        location=response.headers.get('location','')
                        if not location:raise UpstreamError('种子下载跳转缺少目标地址')
                        url=urljoin(url,location)
                        continue
                    if response.status_code!=200:
                        raise UpstreamError('种子下载未完成',response.status_code,120,response.status_code in (401,403))
                    data=bytearray();started=time.monotonic()
                    for chunk in response.iter_bytes():
                        data.extend(chunk)
                        if len(data)>10*1024**2 or time.monotonic()-started>45:
                            raise UpstreamError('种子文件大小或下载时间超过限制',permanent=True)
                    if not data.startswith(b'd'):
                        raise UpstreamError('下载结果不是有效种子文件',permanent=True)
                    return bytes(data)
        raise UpstreamError('种子下载跳转次数超过限制',permanent=True)

class OpenList(Adapter):
    def call(self, operation, body,before_send=None):
        data = self.json('POST', '/api/fs/'+operation, json=body, headers={'Authorization': self.secret.get('token', '')},**({'before_send':before_send} if before_send else {}))
        if data.get('code') != 200:
            code = int(data.get('code', 500))
            if operation in ('get','list') and (code==404 or code==500 and 'object not found' in str(data.get('message','')).lower()):raise CloudObjectMissing()
            raise UpstreamError('网盘操作失败，请在账号页检查授权与目录权限', code, permanent=code in (401,403))
        return data.get('data')

    def path(self, path):
        return cloud_path(path, self.cfg.get('root', '/'))

    def test(self):
        if self.cfg.get('managed_cloud') and self.cfg.get('driver')=='115 Cloud':
            # OpenList directory caches can outlive a revoked provider Cookie.
            # Prove current provider authorization instead of a cached listing.
            from .feeds import Share115
            result=Share115(self.row).request('GET','/files',params={'aid':1,'cid':'0','limit':1,'offset':0,'format':'json'})
            return {'ok':True,'authorization_required':False,'entries':len(result.get('data') or []),'capabilities':CAPABILITIES['openlist']}
        result = self.list(self.cfg.get('root', '/'), 1)
        return {'ok': True, 'entries': len(result.get('content') or []), 'capabilities': CAPABILITIES['openlist']}

    def list(self, path, page=1):
        return self.call('list', {'path': self.path(path), 'password': self.secret.get('path_password',''),
                                 'page': page, 'per_page': 100, 'refresh': False}) or {}

    def stat(self, path):
        return self.call('get', {'path': self.path(path), 'password': self.secret.get('path_password','')}) or {}

    def link(self, path, ua,priority=False):
        from .tv_playback import only_proxy,playback_path
        if only_proxy(self.cfg):
            raise NeedsProxy('当前安装驱动的私有文件接口需要授权头，不能裸302；请使用账号流式代理')
        # /fs/get may return OpenList's own /p URL when WebProxy is enabled.
        # Managed /fs/link exposes the real provider reference to the server
        # only; vendor headers are inspected and never sent to clients.
        raw_api=bool(self.cfg.get('managed_cloud'))
        data = self.json('POST', '/api/fs/link' if raw_api else '/api/fs/get', json={'path': playback_path(self.cfg,path), 'password': self.secret.get('path_password','')},headers={'Authorization': self.secret.get('token',''), 'User-Agent': ua},playback_priority=priority)
        if data.get('code') != 200:
            if int(data.get('code',500)) in (404,500) and 'failed to get file: object not found' in str(data.get('message','')).lower():raise CloudObjectMissing()
            raise UpstreamError('无法取得网盘直链', int(data.get('code',500)))
        result = data.get('data') or {}
        url = result.get('url' if raw_api else 'raw_url', '')
        if not url:
            raise UpstreamError('驱动未提供直链')
        if urlsplit(url).hostname==self.host:raise NeedsProxy('返回的是OpenList代理地址，不是网盘CDN直链；请使用VPS代理')
        if urlsplit(url).scheme!='https':raise NeedsProxy('该地址不是HTTPS，当前安全播放入口要求通过VPS代理转发')
        headers=result.get('header') if raw_api else None
        if isinstance(headers,dict):
            required=[k for k,v in headers.items() if v and not (k.lower()=='user-agent' and (v==ua or v==[ua]))]
            if required:
                # Driver headers can be optional hints (115 includes Cookie
                # even when its signed CDN URL works anonymously). Prove that
                # the URL works WITHOUT them; never forward them to a player.
                try:return anonymous_media_link(url,ua)
                except Exception as e:
                    if isinstance(e,Deferred):raise
                    if isinstance(e,EndpointUnavailable):raise Deferred(e.safe_message,retry_after=30) from None
                    if isinstance(e,httpx.TransportError):
                        from .play_deadline import remaining,SlowResolution
                        if remaining() is not None:raise SlowResolution() from None
                        raise Deferred('匿名媒体探测暂未完成，保留授权并低频重试',retry_after=30) from None
                    if isinstance(e,UpstreamError) and e.status==429:raise
                    if isinstance(e,UpstreamError) and e.status in (401,403):raise DirectFileDenied(e.status) from None
                    raise NeedsProxy('该文件免Cookie直链验证未通过，驱动附带'+', '.join(required[:5])+'请求头；可使用已验证的VPS代理') from None
        endpoint(url)
        return url

    def proxy_link(self,path,ua,priority=False):
        data=self.json('POST','/api/fs/get',json={'path':self.path(path),'password':self.secret.get('path_password','')},headers={'Authorization':self.secret.get('token',''),'User-Agent':ua},playback_priority=priority)
        if data.get('code')!=200:raise UpstreamError('无法取得网盘代理引用',int(data.get('code',500)))
        result=data.get('data') or {}
        # OpenList performs vendor-specific authentication/header handling. The
        # signed reference and its management token never reach the client.
        return {'url':self.base+'/p'+quote(self.path(path),safe='/')+'?sign='+quote(result.get('sign',''),safe=''),'headers':{'Authorization':self.secret.get('token','')},'host':self.host,'allow_private':bool(self.cfg.get('allow_private'))}

    def upload(self, source, remote,rate_kib=0):
        size = source.stat().st_size
        with source.open('rb') as f:
            def chunks():
                start=time.monotonic();sent=0
                while data:=f.read(65536):
                    yield data
                    sent+=len(data)
                    delay=sent/max(1,rate_kib*1024)-(time.monotonic()-start)
                    if delay>0:time.sleep(min(delay,1))
            result = self.request('PUT', '/api/fs/put', content=chunks() if rate_kib else f,
                headers={'Authorization': self.secret.get('token',''), 'File-Path': quote(self.path(remote), safe=''),
                         'As-Task': 'false', 'Content-Length': str(size), 'Content-Type': 'application/octet-stream'}).json()
        if result.get('code') != 200:
            raise UpstreamError('网盘上传未完成')
        return result

    def copy(self, source, destination):
        return self.call('copy', {'src_dir': posixpath.dirname(self.path(source)),
                                 'dst_dir': self.path(destination), 'names': [posixpath.basename(source)]})

class VerifiedMediaURL(str):
    """Only constructed after the same-UA anonymous bounded media probe."""
    def __new__(cls,value,total_size=None,ua=''):
        result=super().__new__(cls,value);result.verified_total_size=total_size;result.verified_ua=ua;return result

def anonymous_media_link(url,ua):
    from .network_pool import range_client
    with range_client() as client:
        for _ in range(4):
            if hasattr(client,'cookies'):client.cookies.clear()
            if urlsplit(url).scheme!='https':raise UpstreamError('免Cookie直链跳转不是HTTPS')
            endpoint(url)
            from .play_deadline import timeout
            bounded=timeout()
            with client.stream('GET',url,headers={'User-Agent':ua,'Range':'bytes=0-0','Accept-Encoding':'identity'},**({'timeout':bounded} if bounded else {})) as r:
                if r.status_code in (301,302,303,307,308):
                    if not r.headers.get('location'):raise UpstreamError('免Cookie直链缺少跳转地址')
                    url=urljoin(url,r.headers['location']);continue
                if r.status_code not in (200,206):raise UpstreamError('免Cookie直链暂不可用',r.status_code)
                kind=r.headers.get('content-type','').lower()
                stream=r.iter_bytes(chunk_size=1)
                if any(t in kind for t in ('text/html','application/json','mpegurl')) or not next(stream,b''):
                    raise UpstreamError('免Cookie直链没有返回媒体字节')
                # Finish exactly one byte so a well-behaved Range server can
                # reuse TCP/TLS. Never drain a server that ignores Range.
                if r.status_code==206 and r.headers.get('content-length')=='1' and next(stream,b''):
                    raise UpstreamError('免Cookie单字节范围响应长度不符')
                total=re.fullmatch(r'bytes 0-0/(\d+)',r.headers.get('content-range','')) if r.status_code==206 else None
                return VerifiedMediaURL(url,int(total[1]) if total else None,ua)
    raise UpstreamError('免Cookie直链跳转次数超过限制')

class MTeam(Adapter):
    def call(self, path, body=None, form=None):
        result = self.json('POST', path, json=body, data=form, headers={'x-api-key': self.secret.get('token','')})
        if str(result.get('code')) not in ('0', 'SUCCESS', '200'):
            raise UpstreamError('馒头接口未授权或参数不被接受，请检查 API 地址和令牌', permanent=True)
        return result.get('data')

    def test(self):
        self.call('/api/member/profile')
        return {'ok': True, 'capabilities': CAPABILITIES['mteam']}

    def search(self, identity, title):
        from .security import digest,seal
        key=digest('mteam:'+str(self.row['id'])+':'+title)
        with db.tx() as c:
            c.execute('SELECT pg_advisory_xact_lock(hashtextextended(%s,3))',(key,))
            cached=c.execute('SELECT value FROM source_search_cache WHERE key=%s AND expires_at>now()',(key,)).fetchone()
            if cached:return unseal(cached['value'])
            result=self._search(title)
            c.execute("INSERT INTO source_search_cache(key,value,expires_at) VALUES(%s,%s,now()+interval '15 minutes') ON CONFLICT(key) DO UPDATE SET value=excluded.value,expires_at=excluded.expires_at",(key,seal(result)))
            return result

    def _search(self,title):
        body = {'mode': 'normal', 'keyword': title, 'pageNumber': 1, 'pageSize': 50, 'visible': 1}
        data = self.call('/api/torrent/search', body) or {}
        return [{'id': str(x['id']), 'title': x.get('name',''), 'alt_title':x.get('smallDescr',''), 'size': int(x.get('size',0)),
                 'seeders': int((x.get('status') or {}).get('seeders',0)),
                 'discount':(x.get('status') or {}).get('discount','UNKNOWN'),'discount_until':promotion_expiry((x.get('status') or {}).get('discountEndTime')),
                 'imdb': x.get('imdb',''), 'source': str(self.row['id']), 'kind': 'torrent'} for x in data.get('data', [])]

    def torrent(self, candidate):
        if self.cfg.get('download_cost_mode','allow')!='allow':
            detail=self.call('/api/torrent/detail',form={'id':candidate['id']}) or {}
            candidate['discount']=(detail.get('status') or {}).get('discount','UNKNOWN')
            candidate['discount_until']=promotion_expiry((detail.get('status') or {}).get('discountEndTime'))
        url = self.call('/api/torrent/genDlToken', form={'id': candidate['id']})
        if not isinstance(url, str):
            raise UpstreamError('馒头未返回种子链接')
        # 令牌只发送到该站 API 主机。重定向不携带 x-api-key。
        return self.download_torrent(url)

def promotion_expiry(value):
    if not value:return None
    from datetime import datetime
    from zoneinfo import ZoneInfo
    try:
        if str(value).replace('.','',1).isdigit():return int(float(value)/(1000 if float(value)>10**12 else 1))
        parsed=datetime.fromisoformat(str(value).replace('Z','+00:00'))
        return int((parsed if parsed.tzinfo else parsed.replace(tzinfo=ZoneInfo('Asia/Shanghai'))).timestamp())
    except (ValueError,TypeError):return 1  # Unparseable deadline is unsafe, not unlimited.

class Torznab(Adapter):
    def api_url(self):
        return self.base if self.base.endswith('/api') else self.base+'/api'

    def test(self):
        r = self.request('GET', self.api_url(), params={'t':'caps','apikey':self.secret.get('token','')})
        root=ET.fromstring(r.content)
        if root.tag!='caps':
            raise UpstreamError('Torznab 未返回能力声明，请检查站点路径与 API Key',permanent=True)
        return {'ok':True,'capabilities':CAPABILITIES['torznab']}

    def search(self, identity, title):
        r = self.request('GET', self.api_url(), params={'t':'search','q':title,'apikey':self.secret.get('token',''),'limit':50})
        root = ET.fromstring(r.content)
        if root.tag!='rss':
            raise UpstreamError('Torznab 检索未被接受，请检查索引器状态',permanent=True)
        rows = []
        for item in root.findall('.//item')[:50]:
            attrs = {x.get('name'):x.get('value') for x in item if x.tag.endswith('attr')}
            enclosure = item.find('enclosure')
            url = enclosure.get('url','') if enclosure is not None else item.findtext('link','')
            rows.append({'id':item.findtext('guid',url), 'title':item.findtext('title',''),
                         'size':int(attrs.get('size', enclosure.get('length',0) if enclosure is not None else 0)),
                         'download_factor':attrs.get('downloadvolumefactor'),
                         'seeders':int(attrs.get('seeders',0)), 'source':str(self.row['id']), 'url':url,'kind':'torrent'})
        return rows

    def torrent(self, candidate):
        return self.download_torrent(unseal(candidate['url_secret'])['url'] if candidate.get('url_secret') else candidate['url'])

class RSS(Adapter):
    def search(self,identity,title):
        from .feeds import parse_rss,fetch_rss
        with account_slot(self.row):raw=fetch_rss(self.secret['feed_url'])
        return [{'id':x['guid'],'title':x['title'],'size':x['size'],'seeders':1,'source':str(self.row['id']),'url':x['url'],'rss':True} for x in parse_rss(raw)]

    def test(self):
        self.search({},'')
        return {'ok':True,'capabilities':CAPABILITIES['rss']}

    def torrent(self,candidate):
        return self.download_torrent(unseal(candidate['url_secret'])['url'] if candidate.get('url_secret') else candidate['url'])

class QBittorrent(Adapter):
    def __init__(self, row):
        super().__init__(row)
        self.cookie = ''

    def api(self, method, path, **kwargs):
        if not self.cookie:
            r = self.request('POST','/api/v2/auth/login',data={'username':self.secret.get('username',''), 'password':self.secret.get('password','')},headers={'Referer': self.base})
            if r.status_code not in (200,204) or not r.cookies or (r.status_code==200 and r.text.strip()!='Ok.'):
                raise UpstreamError('qBittorrent 登录失败', permanent=True)
            self.cookie = r.headers.get('set-cookie','').split(';')[0]
        return self.request(method, '/api/v2/'+path, headers={'Cookie':self.cookie, 'Referer':self.base}, **kwargs)

    def test(self):
        return {'ok':True,'version':self.api('GET','app/version').text,'capabilities':CAPABILITIES['qbittorrent']}

    def find(self, tag):
        return self.api('GET','torrents/info',params={'tag':tag}).json()

    def add(self, torrent, tag, directory, limit):
        found = self.find(tag)
        if found:
            return found[0]['hash']
        if len(torrent)>10*1024*1024 or not torrent.startswith(b'd'):
            raise UpstreamError('下载结果不是有效大小的种子文件', permanent=True)
        r = self.api('POST','torrents/add', files={'torrents':('resource.torrent',torrent,'application/x-bittorrent')},
                     data={'savepath':directory,'tags':tag,'autoTMM':'false','dlLimit':str(limit*1024),'paused':'false','stopped':'false'})
        if r.status_code not in (200,204) or (r.status_code==200 and r.text.strip()!='Ok.'):
            raise UpstreamError('下载器未接受任务')
        return ''

    def files(self, torrent_hash):
        return self.api('GET','torrents/files',params={'hash':torrent_hash}).json()

    def stop(self,torrent_hash):
        try:
            self.api('POST','torrents/stop',data={'hashes':torrent_hash})
        except UpstreamError as e:
            if e.status!=404:raise
            self.api('POST','torrents/pause',data={'hashes':torrent_hash})

    def start(self,torrent_hash):
        try:self.api('POST','torrents/start',data={'hashes':torrent_hash})
        except UpstreamError as e:
            if e.status!=404:raise
            self.api('POST','torrents/resume',data={'hashes':torrent_hash})

class Emby(Adapter):
    def api(self, method, path, **kwargs):
        headers=kwargs.pop('headers',{})|{'X-Emby-Token':self.secret.get('token','')}
        return self.request(method,path,headers=headers,**kwargs)

    def test(self):
        r = self.api('GET','/System/Info').json()
        return {'ok':True,'version':r.get('Version'),'capabilities':CAPABILITIES['emby']}

    def find(self, identity):
        if identity.get('source')=='local_music':
            from . import music,libraries
            from .security import safe_name
            meta=music.local_metadata(identity)
            folder=safe_name(meta['_title'])+' [local_musicid='+str(identity['media_id'])+']'
            path=str(libraries.location(identity,meta,folder)).replace(str(__import__('orchestrator.config',fromlist=['ROOT']).ROOT/'library'),'/media/jianwei')
            values=self.api('GET','/Items',params={'Recursive':'true','IncludeItemTypes':'Audio','SearchTerm':meta['_title'],'Fields':'Path,MediaSources,MediaStreams,ProviderIds','Limit':100}).json().get('Items',[])
            return [x for x in values if x.get('Path','').startswith(path.rstrip('/')+'/')]
        provider = identity.get('source','tmdb')
        kind = 'MusicAlbum' if identity.get('media_type')=='music' else 'Movie' if identity.get('media_type') == 'movie' else 'Series'
        if identity.get('source')=='musicbrainz':provider='MusicBrainzReleaseGroup'
        data = self.api('GET','/Items',params={'Recursive':'true','IncludeItemTypes':kind,'AnyProviderIdEquals':provider+'.'+str(identity['media_id']),
                                              'Fields':'ProviderIds,Path,MediaSources','Limit':20}).json()
        found=[]
        for x in data.get('Items',[]):
            if identity.get('library_id'):
                from . import library_routes
                target=library_routes.target(identity)
                if not any(x.get('Path','').startswith(p.rstrip('/')+'/') for p in target['paths']):continue
            ids={k.lower():str(v) for k,v in x.get('ProviderIds',{}).items()}
            if ids.get(provider.lower()) != str(identity['media_id']):
                continue
            if kind == 'Series' and identity.get('episode'):
                episodes=self.api('GET','/Shows/'+str(x['Id'])+'/Episodes',params={'Season':int(identity.get('season',1)),'Fields':'ProviderIds,Path,MediaSources,MediaStreams','Limit':500}).json()
                found.extend(e for e in episodes.get('Items',[]) if int(e.get('IndexNumber',0))==int(identity['episode']))
            else:
                found.append(x)
        return found

    def changed(self, paths):
        self.api('POST','/Library/Media/Updated',json={'Updates':[{'Path':p,'UpdateType':'Created'} for p in paths[:100]]})

    def probe(self,item_id,source_id=''):
        from .background_budget import busy
        if busy():raise Deferred('主机繁忙，媒体探测稍后继续，优先保障播放',retry_after=60)
        # STRM streams are probed by PlaybackInfo, not by a metadata refresh.
        # This call emits no Sessions/Playing events or watch-time updates.
        users=self.api('GET','/Users').json()
        owner=next((u for u in users if u.get('Policy',{}).get('IsAdministrator') and not u.get('Policy',{}).get('IsDisabled')),None)
        if not owner:raise Deferred('缺少可用于媒体探测的 Emby 管理用户',retry_after=600)
        from .probe_guard import permission
        with permission(item_id):
            result=self.api('POST','/Items/'+str(item_id)+'/PlaybackInfo',json={'UserId':owner['Id'],'IsPlayback':True,'EnableDirectPlay':True,'EnableDirectStream':False,'EnableTranscoding':False,'AutoOpenLiveStream':False,**({'MediaSourceId':source_id} if source_id else {})},timeout=90).json()
        sources=result.get('MediaSources') or []
        if source_id:sources=[s for s in sources if s.get('Id')==source_id]
        if result.get('ErrorCode') or not sources or not any(s.get('MediaStreams') for s in sources):
            raise Deferred('Emby 尚未取得真实媒体编码信息，保留资源并稍后重试',retry_after=300)
        return {'Id':str(item_id),'MediaSources':sources}

class Twilight(Adapter):
    def api(self, method, path, **kwargs):
        r = self.request(method,path,headers={'X-API-Key':self.secret.get('token','')},**kwargs)
        data=r.json()
        return data.get('data',data)

    def test(self):
        data=self.api('GET','/api/v2/integrations/media-requests',params={'page':1})
        return {'ok':True,'protocol':data.get('protocol'),'capabilities':CAPABILITIES['twilight']}

def dian_adapter(row):
    from .dianying import Dianying
    return Dianying(row)

REGISTRY = {'mteam':MTeam,'torznab':Torznab,'rss':RSS,'dianying':dian_adapter,'openlist':OpenList,'qbittorrent':QBittorrent,'emby':Emby,'twilight':Twilight}
CAPABILITIES['dianying']={'search':True,'share_intake':True,'browser_ui':True,'tmdb_identity':True,'torrent':False}

def adapter(row):
    return REGISTRY[row['kind']](row)
