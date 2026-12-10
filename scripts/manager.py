#!/usr/bin/env python3
"""Root-only host operations, exposed to the API through a bounded Unix socket."""
import contextlib,fcntl,hashlib,hmac,http.server,json,os,pathlib,re,secrets,shutil,socketserver,stat,subprocess,sys,tarfile,tempfile,threading,time,urllib.request
ROOT=pathlib.Path(os.getenv('JW_INSTALL_ROOT','/srv/jianwei-media'))
LEGACY=pathlib.Path(os.getenv('JW_LEGACY_ROOT','/srv/emby-cloud'))
STATE=ROOT/'runtime/host'
SOCKET=pathlib.Path('/run/jianwei/control.sock')
REPO='czy-code-923/jianwei-media-orchestrator'
lock=threading.Lock()
HOST_FILES=('compose.yaml','VERSION','scripts/manager.py','scripts/backup-daily.sh','scripts/storage_maintenance.py','scripts/lease_recovery.py','scripts/service_recovery.py','deploy/chromium-seccomp.json','deploy/chromium.apparmor')

def run(args,timeout=600,input=None):
    r=subprocess.run(args,cwd=ROOT,capture_output=True,input=input,timeout=timeout)
    if r.returncode: raise RuntimeError('command failed: '+str(args[0]))
    return r.stdout
def read(name,default=None):
    p=STATE/name
    return json.loads(p.read_text()) if p.exists() else (default or {})
def write(name,data):
    STATE.mkdir(parents=True,exist_ok=True,mode=0o700)
    p=STATE/name;t=p.with_suffix('.tmp');t.write_text(json.dumps(data,indent=2));t.chmod(0o600);t.replace(p)
def progress(phase,**kw):write('status.json',{'phase':phase,'at':int(time.time()),**kw})
def dc(*args):return run(['docker','compose','--env-file',str(ROOT/'.env'),'-f',str(ROOT/'compose.yaml'),*args])

def transfer_directory():
    env=environ()
    if not env.get('JW_BROWSER_TOKEN'):
        env['JW_BROWSER_TOKEN']=secrets.token_urlsafe(32);saveenv(env)
    directory=ROOT/'runtime/openlist-transfer'
    if directory.is_symlink():raise ValueError('OpenList temporary directory must not be a symlink')
    directory.mkdir(parents=True,exist_ok=True)
    os.chown(directory,10004,10004);directory.chmod(0o700)
    browser_security()

def browser_security():
    source=ROOT/'deploy/chromium.apparmor'
    if not source.exists():return
    env=environ();enabled=pathlib.Path('/sys/module/apparmor/parameters/enabled')
    if enabled.exists() and enabled.read_text().strip()=='Y':
        if not shutil.which('apparmor_parser'):raise ValueError('AppArmor is enabled; install its parser before starting the sandboxed collector')
        target=pathlib.Path('/etc/apparmor.d/jianwei-collector')
        if target.is_symlink():raise ValueError('Collector AppArmor profile must not be a symlink')
        target.write_bytes(source.read_bytes().replace(b'\r\n',b'\n'));target.chmod(0o644)
        run(['apparmor_parser','-r',str(target)])
        env['JW_BROWSER_APPARMOR']='jianwei-collector'
    else:env['JW_BROWSER_APPARMOR']='unconfined'  # No host AppArmor LSM to configure.
    saveenv(env)
def environ():return dict(line.split('=',1) for line in (ROOT/'.env').read_text().splitlines() if '=' in line and not line.startswith('#'))
def saveenv(values):
    text='\n'.join(k+'='+str(v) for k,v in values.items())+'\n'
    p=ROOT/'.env';p.write_text(text);p.chmod(0o600)
def fetch(url, asset=False):
    headers={'User-Agent':'jianwei-media-updater','Accept':'application/vnd.github+json'}
    cred=read('github.json').get('token','')
    if asset:headers['Accept']='application/octet-stream'
    if cred and url.startswith('https://api.github.com/'):headers['Authorization']='Bearer '+cred
    return urllib.request.urlopen(urllib.request.Request(url,headers=headers),timeout=45)
def check():
    with fetch('https://api.github.com/repos/'+REPO+'/releases/latest') as r:d=json.load(r)
    return {'tag':d['tag_name'],'url':d['html_url'],'current':(ROOT/'VERSION').read_text().strip()}

def storage_status():
    from storage_maintenance import options
    files=[p for p in (ROOT/'backups').glob('*.tar.age') if p.is_file() and not p.is_symlink()]
    return {'policy':options(read('storage-policy.json')),'backup_count':len(files),'backup_bytes':sum(p.stat().st_size for p in files),'last_cleanup':read('backup-retention.json'),'warning':read('storage-warning.json')}

def prune_images():
    # Only this application's version tags. Never Docker volume/system prune.
    ids=run(['docker','ps','-aq']).decode().split()
    live=json.loads(run(['docker','inspect',*ids])) if ids else []
    protected={x['Image'] for x in live}
    previous=read('previous.json').get('env',{}).get('JW_IMAGE')
    if previous:
        try:protected.add(json.loads(run(['docker','image','inspect',previous]))[0]['Id'])
        except RuntimeError:pass
    tags=run(['docker','image','ls','jianwei-media','--format','{{.Tag}}']).decode().split()
    tags=sorted([t for t in tags if re.fullmatch(r'\d+\.\d+\.\d+',t)],key=lambda t:tuple(map(int,t.split('.'))),reverse=True)
    removed=[]
    for tag in tags[2:]:
        ref='jianwei-media:'+tag
        image=json.loads(run(['docker','image','inspect',ref]))[0]['Id']
        if image in protected:continue
        run(['docker','image','rm',ref]);removed.append(tag)
    return removed

def maintain_storage():
    from storage_maintenance import prune,options
    try:
        cfg=options(read('storage-policy.json'));previous=read('previous.json')
        if cfg['backup_count']==1 and previous:
            # Program rollback preserves the additive live DB. Single-snapshot
            # mode keeps latest disaster recovery data, not historical states.
            candidates=sorted((ROOT/'backups').glob('*.tar.age'),reverse=True)
            if candidates and (len(candidates)>1 or previous.get('backup',{}).get('file')!=candidates[0].name):
                latest=candidates[0];side=latest.with_name(latest.name+'.sha256')
                if latest.is_symlink() or side.is_symlink() or not side.is_file():raise ValueError('Single snapshot is not verified')
                wanted=side.read_text().strip().split()[0]
                if hashlib.file_digest(latest.open('rb'),'sha256').hexdigest()!=wanted:raise ValueError('Single snapshot checksum failed')
                if previous.get('backup',{}).get('file')!=latest.name:
                    previous['backup']={'file':latest.name,'sha256':wanted,'single_snapshot':True}
                    write('previous.json',previous)
        result=prune(ROOT,cfg,previous.get('backup'))
        result['image_tags_removed']=len(prune_images());(STATE/'storage-warning.json').unlink(missing_ok=True);return result
    except (ValueError,RuntimeError,OSError):
        # Maintenance failure must not discard a valid backup or roll back a
        # healthy application. Unsafe deletion always stops without widening it.
        write('storage-warning.json',{'at':int(time.time()),'message':'磁盘维护未完成，恢复点和现有服务保留，请检查备份校验与Docker状态'})
        return {'warning':'磁盘维护未完成；备份和服务保持，请检查系统状态'}
def backup():
    STATE.mkdir(parents=True,exist_ok=True)
    with (STATE/'backup-io.lock').open('a') as guard:
        fcntl.flock(guard,fcntl.LOCK_EX)
        return _backup()

def _backup():
    dst=ROOT/'backups';dst.mkdir(exist_ok=True,mode=0o700)
    identity=STATE/'backup.agekey'
    if not identity.exists():run(['age-keygen','-o',str(identity)]);identity.chmod(0o600)
    recipient=run(['age-keygen','-y',str(identity)]).decode().strip()
    stamp=time.strftime('%Y%m%d-%H%M%S')
    out=dst/(stamp+'.tar.age');partial=out.with_name(out.name+'.partial')
    if out.exists() or partial.exists():raise ValueError('同秒备份已存在，请稍后再试')
    with tempfile.TemporaryDirectory(dir=STATE) as temp:
        t=pathlib.Path(temp);(t/'database.sql').write_bytes(dc('exec','-T','database','pg_dump','-U','jianwei','--clean','--if-exists','jianwei'))
        encrypt=subprocess.Popen(['nice','-n','10','age','-r',recipient,'-o',str(partial)],stdin=subprocess.PIPE,stdout=subprocess.DEVNULL,stderr=subprocess.PIPE)
        try:
          with tarfile.open(fileobj=encrypt.stdin,mode='w|') as a:
            a.add(t/'database.sql',arcname='database.sql')
            a.add(ROOT/'.env',arcname='.env')
            for name in ['master.key','metadata']:
                p=ROOT/'runtime/data'/name
                if p.exists():a.add(p,arcname='data/'+name)
            for name in ['compose.yaml','VERSION','runtime/qbittorrent']:
                p=ROOT/name
                if p.exists():a.add(p,arcname=name)
            library=pathlib.Path(environ().get('JW_LIBRARY',str(ROOT/'runtime/library')))
            if not library.is_absolute():library=ROOT/library
            # Existing installs deliberately share this exact STRM tree with
            # Emby. Permit that tree, never the legacy runtime or media parent.
            legacy_library=LEGACY/'runtime/media/jianwei'
            inside_root=library.resolve().is_relative_to(ROOT.resolve()) and library.resolve()!=ROOT.resolve()
            shared_library=library.absolute()==legacy_library.absolute() and library.resolve()==legacy_library.absolute()
            if library.is_symlink() or not (inside_root or shared_library):raise ValueError('Library backup path is outside approved media roots')
            for p in sorted(library.rglob('*')) if library.exists() else []:
                if p.is_symlink():raise ValueError('Library backup rejects symlinks')
                if p.is_file() and p.suffix.lower() in ('.strm','.nfo','.jpg','.jpeg','.png','.json','.srt','.ass','.ssa','.vtt','.sub','.idx'):
                    a.add(p,arcname='library/'+str(p.relative_to(library)),recursive=False)
            quarantine=ROOT/'runtime/data/quarantine/mappings'
            if quarantine.is_symlink():raise ValueError('Mapping quarantine rejects symlinks')
            for p in sorted(quarantine.rglob('*')) if quarantine.exists() else []:
                if p.is_symlink():raise ValueError('Mapping quarantine rejects symlinks')
                if p.is_file() and p.suffix.lower()=='.strm':
                    a.add(p,arcname='data/quarantine/mappings/'+str(p.relative_to(quarantine)),recursive=False)
            raw=json.dumps({'schema':1,'version':(ROOT/'VERSION').read_text().strip(),'video_files_included':False,'library_sidecars_included':True}).encode()
            entry=tarfile.TarInfo('backup-manifest.json');entry.size=len(raw);a.addfile(entry,__import__('io').BytesIO(raw))
          encrypt.stdin.close()
          if encrypt.wait(timeout=600):raise RuntimeError('加密备份未完成')
        except Exception:
          encrypt.kill();encrypt.wait();partial.unlink(missing_ok=True);raise
    partial.replace(out);checksum=hashlib.file_digest(out.open('rb'),'sha256').hexdigest()
    side=out.with_name(out.name+'.sha256');side.write_text(checksum+'\n');side.chmod(0o600)
    result={'file':out.name,'sha256':checksum}
    result['retention']=maintain_storage()
    return result
def health():
    for _ in range(30):
        try:
            with urllib.request.urlopen('http://127.0.0.1:13100/health',timeout=3) as r:
                if json.load(r).get('ok'):return
        except Exception:pass
        time.sleep(2)
    raise RuntimeError('health check failed')
def rollback():
    previous=read('previous.json')
    if not previous:raise ValueError('没有可回滚版本')
    old_compose=STATE/'previous-source'/'compose.yaml'
    if old_compose.exists() and '  collector:' not in old_compose.read_text() and '  collector:' in (ROOT/'compose.yaml').read_text():
        dc('rm','--stop','--force','collector')
    for name in HOST_FILES:
        source=STATE/'previous-source'/name
        if source.exists():shutil.copyfile(source,ROOT/name)
    saveenv(previous['env']);dc('up','-d','--no-deps','openlist','api','worker','scheduler');health()
    progress('rolled_back',version=previous['version'])
    return {'message':'已回滚应用；加法数据库结构保留'}
def upgrade(body):
    tag=body.get('tag','')
    if not re.fullmatch(r'v\d+\.\d+\.\d+(?:-[a-z]+\.\d+)?',tag):raise ValueError('无效版本标签')
    with fetch('https://api.github.com/repos/'+REPO+'/releases/tags/'+tag) as r:release=json.load(r)
    if release.get('draft'):raise ValueError('拒绝安装未发布版本')
    assets={x['name']:x for x in release['assets']}
    version=tag[1:];name='jianwei-media-'+version+'-image.tar.gz'
    source='jianwei-media-'+version+'-source.tar.gz'
    with tempfile.TemporaryDirectory(dir=STATE) as temp:
        temp=pathlib.Path(temp)
        for n in ['SHA256SUMS',name,source,'release.json']:
            a=assets[n]
            # Authenticated asset API supports a future private repository.
            url=a['url'] if read('github.json').get('token') else a['browser_download_url']
            with fetch(url,asset=True) as r,(temp/n).open('wb') as f:shutil.copyfileobj(r,f)
        sums=dict((line.split('  ',1)[1],line.split('  ',1)[0]) for line in (temp/'SHA256SUMS').read_text().splitlines())
        for n in [name,source,'release.json']:
            if hashlib.file_digest((temp/n).open('rb'),'sha256').hexdigest()!=sums[n]:raise ValueError('发布校验失败')
        meta=json.loads((temp/'release.json').read_text())
        if meta['version']!=version or meta['schema']!=1:raise ValueError('数据库版本需要人工迁移')
        unpack=temp/'unpacked';unpack.mkdir()
        with tarfile.open(temp/source) as archive:
            archive.extractall(unpack,filter='data')
        tree=unpack/'source'
        if (tree/'VERSION').read_text().strip()!=version:raise ValueError('源码版本不匹配')
        # The verified source is retained for audit; host scripts and compose are
        # updated from the same release and restored together on failure.
        previous_source=STATE/'previous-source';previous_source.mkdir(exist_ok=True)
        for source_name in HOST_FILES:
            if not (ROOT/source_name).exists():continue
            target=previous_source/source_name;target.parent.mkdir(parents=True,exist_ok=True)
            shutil.copyfile(ROOT/source_name,target)
        backup_info=backup();old=environ();oldversion=(ROOT/'VERSION').read_text().strip()
        write('previous.json',{'env':old,'version':oldversion,'backup':backup_info})
        run(['docker','load','-i',str(temp/name)])
        image=run(['docker','image','inspect','jianwei-media:'+version,'--format','{{.Id}}']).decode().strip()
        try:
            for name in HOST_FILES:
                if (tree/name).exists():
                    (ROOT/name).parent.mkdir(parents=True,exist_ok=True);shutil.copyfile(tree/name,ROOT/name)
            transfer_directory()
            saveenv(old|{'JW_IMAGE':image,'JW_BROWSER_TOKEN':environ().get('JW_BROWSER_TOKEN') or secrets.token_urlsafe(32),'JW_BROWSER_APPARMOR':environ().get('JW_BROWSER_APPARMOR','docker-default')})
            # Confirm all old app processes stopped before releasing legacy or
            # owned leases. Durable transfer intents and real playback survive.
            recovery=ROOT/'scripts/service_recovery.py'
            if recovery.is_file():run(['python3',str(recovery),'capture','--project','jianwei-media'])
            dc('stop','worker','api','scheduler')
            from lease_recovery import recover
            recover(run,dc,drained=True)
            dc('up','-d','--no-deps','openlist','collector','api','worker','scheduler');health()
            if recovery.is_file():run(['python3',str(recovery),'finish','--project','jianwei-media']);install_recovery()
            releases=ROOT/'releases';releases.mkdir(exist_ok=True)
            shutil.copyfile(temp/source,releases/source)
            progress('completed',version=version)
            # previous.json now points to this upgrade's recovery snapshot.
            # Re-evaluate retention immediately instead of keeping the obsolete
            # protected snapshot until tomorrow's backup.
            maintain_storage()
        except Exception:rollback();raise
    return {'message':'版本已更新'}
def certificate(body,renew=False):
    current=read('domain.json');domain=body.get('domain') or current.get('domain','')
    if not re.fullmatch(r'(?:[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?\.)+[a-z]{2,63}',domain):raise ValueError('域名格式无效')
    for p in (LEGACY/'runtime/network').glob('desired-*.json'):
        if json.loads(p.read_text()).get('domain')==domain:raise ValueError('域名已被旧后台使用')
    network=LEGACY/'runtime/network';base=network/'letsencrypt'
    credentials=STATE/'cloudflare.ini'
    if body.get('cloudflare_token'):
        token=body['cloudflare_token']
        if not re.fullmatch(r'[A-Za-z0-9_-]{20,200}',token):raise ValueError('Token 格式无效')
        credentials.write_text('dns_cloudflare_api_token = '+token+'\n');credentials.chmod(0o600)
    if not credentials.exists():raise ValueError('请配置 DNS Token')
    email=body.get('email') or current.get('email')
    if not email or not (body.get('accept_terms') or current.get('accept_terms')):raise ValueError('需联系邮箱与证书条款确认')
    run(['certbot','certonly','--non-interactive','--agree-tos','--email',email,'--dns-cloudflare','--dns-cloudflare-credentials',str(credentials),'--dns-cloudflare-propagation-seconds','30','--cert-name','jw-'+domain,'-d',domain,'--keep-until-expiring','--config-dir',str(base),'--work-dir',str(network/'work'),'--logs-dir',str(network/'logs')],timeout=300)
    folder=base/'companions';folder.mkdir(exist_ok=True)
    enabled=not renew or current.get('status')=='enabled'
    snippet=folder/('jianwei-media.caddy' if enabled else 'jianwei-media.disabled')
    snippet.write_text('https://'+domain+' {\n tls /etc/letsencrypt/live/jw-'+domain+'/fullchain.pem /etc/letsencrypt/live/jw-'+domain+'/privkey.pem\n reverse_proxy 127.0.0.1:13100\n}\n')
    ingress=network/'Caddyfile';old=ingress.read_text();line='import /etc/letsencrypt/companions/*.caddy'
    if line not in old:ingress.write_text(old+'\n'+line+'\n')
    run(['docker','exec','emby-cloud-edge-1','caddy','validate','--config','/etc/caddy/Caddyfile'])
    run(['docker','exec','emby-cloud-edge-1','caddy','reload','--config','/etc/caddy/Caddyfile'])
    if enabled:
        env=environ();env['JW_ORIGINS']='https://'+domain+',http://127.0.0.1:13100,http://localhost:13100';saveenv(env);dc('up','-d','--no-deps','api')
    write('domain.json',current|{'domain':domain,'email':email,'accept_terms':True,'status':'enabled' if enabled else 'disabled','last_certificate_check':int(time.time()),'certificate_deleted':False})
    return {'message':'域名证书已配置'}
def disable():
    p=LEGACY/'runtime/network/letsencrypt/companions/jianwei-media.caddy'
    if p.exists():p.rename(p.with_suffix('.disabled'))
    run(['docker','exec','emby-cloud-edge-1','caddy','reload','--config','/etc/caddy/Caddyfile'])
    write('domain.json',read('domain.json')|{'status':'disabled'})
    return {'message':'公开入口已关闭，数据与证书保留'}

def certificate_status():
    import ssl
    domain=read('domain.json');name=domain.get('domain','')
    result={'exists':False}
    if not re.fullmatch(r'(?:[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?\.)+[a-z]{2,63}',name):return result
    cert=LEGACY/'runtime/network/letsencrypt/live'/('jw-'+name)/'fullchain.pem'
    if cert.is_file():
        data=ssl._ssl._test_decode_cert(str(cert))
        expires=ssl.cert_time_to_seconds(data['notAfter'])
        result={'exists':True,'not_before':ssl.cert_time_to_seconds(data['notBefore']),'expires_at':int(expires),
                'days_remaining':int((expires-time.time())//86400),'renewal_due':expires-time.time()<30*86400,
                'issuer':dict(x[0] for x in data.get('issuer',())).get('organizationName',''),'serial':data.get('serialNumber','')}
    return result
def execute(action,body):
    if action=='status':return read('status.json',{'phase':'idle'})|{'domain':read('domain.json'),'certificate':certificate_status(),'scheduled':read('scheduled.json'),'storage':storage_status()}
    if action=='storage_policy':
        from storage_maintenance import options
        value=options(body);write('storage-policy.json',value);return {'message':'备份保留预算已保存；1份模式只保留最新校验恢复点，新备份成功前保留旧份；程序回滚保留，历史数据快照不保留'}
    if action=='storage_cleanup':
        return maintain_storage()
    if action=='check':return check()
    if action=='credentials':write('github.json',{'token':body.get('token','')});return {'message':'只读仓库凭据已保存'}
    if action=='backup':return backup()
    if action=='upgrade':return upgrade(body)
    if action=='rollback':return rollback()
    if action=='domain_apply':return certificate(body)
    if action=='domain_disable':return disable()
    if action=='certificate_renew':return certificate({},True)
    if action=='certificate_delete':
        domain=read('domain.json')
        if domain.get('status')!='disabled' or body.get('confirm_domain')!=domain.get('domain'):raise ValueError('请先关闭入口并确认要删除的域名')
        run(['certbot','delete','--non-interactive','--cert-name','jw-'+domain['domain'],'--config-dir',str(LEGACY/'runtime/network/letsencrypt')])
        write('domain.json',domain|{'certificate_deleted':True,'certificate_deleted_at':int(time.time())})
        return {'message':'独立管理域名证书已删除，其他域名不受影响'}
    raise ValueError('未开放的主机操作')
def background(action,body):
    try:
        with (STATE/'maintenance.lock').open('a') as f:
            fcntl.flock(f,fcntl.LOCK_EX)
            progress('running',action=action)
            result=execute(action,body);progress('completed',action=action,result=result)
    except Exception as e:progress('failed',action=action,error=type(e).__name__)
    finally:lock.release()

def submit(action,body):
    if not lock.acquire(blocking=False):raise ValueError('已有主机任务')
    threading.Thread(target=background,args=(action,body),daemon=True).start()

def recover_leases():
    from lease_recovery import recover
    while True:
        time.sleep(5)
        try:
            value=recover(run,dc)
            if value.get('recovered'):write('lease-recovery.json',value|{'at':int(time.time())})
        except Exception:
            # Failed inventory/SQL/proc proof never grants extra capacity.
            pass

def scheduled():
    from datetime import datetime
    from zoneinfo import ZoneInfo
    last=0;cert_last=0
    while True:
        time.sleep(60)
        if lock.locked():continue
        try:
            if time.time()-cert_last>86400 and certificate_status().get('exists'):
                cert_last=time.time();submit('certificate_renew',{});continue
            if time.time()-last<3600:continue
            last=time.time()
            config=json.loads(dc('exec','-T','api','python','-c','import json; from orchestrator import db; print(json.dumps(db.system())); db.close()'))
            hour=datetime.now(ZoneInfo('Asia/Shanghai')).hour
            start=int(config.get('maintenance_start',3));end=int(config.get('maintenance_end',5))
            inside=start<=hour<end if start<end else hour>=start or hour<end
            if not config.get('auto_update') or not inside:continue
            release=check()
            sem=lambda v:tuple(int(x) for x in v.removeprefix('v').split('.'))
            if sem(release['tag'])>sem(release['current']):submit('upgrade',{'tag':release['tag']})
        except Exception as e:
            write('scheduled.json',{'error':type(e).__name__,'at':int(time.time())})
class Handler(http.server.BaseHTTPRequestHandler):
    def log_message(self,*args):pass
    def do_POST(self):
        key=(SOCKET.parent/'control.key').read_text().strip()
        if not hmac.compare_digest(key,self.headers.get('X-Control-Key','')):self.send_error(403);return
        n=int(self.headers.get('Content-Length','0'))
        if not 0<n<=16384 or self.path!='/action':self.send_error(400);return
        try:
            data=json.loads(self.rfile.read(n));action=data['action'];body=data.get('body',{})
            if action in ('status','check','credentials'):result=execute(action,body)
            else:
                submit(action,body);result={'phase':'queued','message':'操作已提交，请稍后刷新状态'}
            raw=json.dumps(result).encode();self.send_response(200);self.send_header('Content-Type','application/json');self.send_header('Content-Length',str(len(raw)));self.end_headers();self.wfile.write(raw)
        except Exception:self.send_error(400,'Operation rejected')
class Server(socketserver.ThreadingMixIn,socketserver.UnixStreamServer):daemon_threads=True
def prepare_control():
    # /run is volatile. Recreate the local-only credential on every boot,
    # before accepting API calls; never expose a management TCP listener.
    directory=SOCKET.parent
    if directory.is_symlink():raise ValueError('Unsafe host control directory')
    directory.mkdir(exist_ok=True)
    os.chown(directory,0,10004);directory.chmod(0o750)
    key=directory/'control.key'
    if key.is_symlink():raise ValueError('Unsafe host control key')
    if not key.exists():
        fd=os.open(key,os.O_WRONLY|os.O_CREAT|os.O_EXCL|os.O_NOFOLLOW,0o640)
        with os.fdopen(fd,'w') as stream:stream.write(secrets.token_hex(32))
    info=key.stat()
    if not stat.S_ISREG(info.st_mode) or info.st_nlink!=1 or info.st_uid!=0 or not re.fullmatch('[a-f0-9]{64}',key.read_text().strip()):raise ValueError('Invalid host control key')
    os.chown(key,0,10004);key.chmod(0o640)

def install_recovery():
    helper=ROOT/'scripts/service_recovery.py'
    if not helper.exists():
        # Releases before this host file existed copy a fixed host-file list.
        # Recover this ONE new regular member from their already verified,
        # root-owned retained source archive; never fetch or execute a new URL.
        version=(ROOT/'VERSION').read_text().strip()
        if not re.fullmatch(r'\d+\.\d+\.\d+',version):raise ValueError('Invalid installed release')
        source=ROOT/'releases'/('jianwei-media-'+version+'-source.tar.gz')
        info=source.stat()
        if source.is_symlink() or info.st_uid!=0 or info.st_mode&0o022:raise ValueError('Unsafe retained release')
        with tarfile.open(source) as archive:
            members=[m for m in archive if m.name=='source/scripts/service_recovery.py']
            if len(members)!=1 or not members[0].isfile() or not 0<members[0].size<65536:raise ValueError('Missing host recovery source')
            payload=archive.extractfile(members[0]).read()
        if helper.is_symlink() or helper.parent.is_symlink():raise ValueError('Unsafe host recovery path')
        temporary=helper.with_suffix('.new');temporary.write_bytes(payload);temporary.chmod(0o750);temporary.replace(helper)
    unit='[Unit]\nDescription=Jianwei media bounded local service recovery\nWants=docker.service\nAfter=docker.service network-online.target\n[Service]\nType=oneshot\nExecStart=/usr/bin/python3 '+str(ROOT/'scripts/service_recovery.py')+' tick --project jianwei-media\nTimeoutStartSec=60\nUMask=0077\nNoNewPrivileges=true\nPrivateTmp=true\n'
    pathlib.Path('/etc/systemd/system/jianwei-media-recovery.service').write_text(unit)
    pathlib.Path('/etc/systemd/system/jianwei-media-recovery.timer').write_text('[Unit]\nDescription=Check Jianwei media local service recovery\n[Timer]\nOnBootSec=45s\nOnUnitInactiveSec=30s\nRandomizedDelaySec=3s\nUnit=jianwei-media-recovery.service\n[Install]\nWantedBy=timers.target\n')
    run(['systemctl','daemon-reload']);run(['systemctl','enable','--now','jianwei-media-recovery.timer'])

def install():
    if ROOT!=pathlib.Path(__file__).resolve().parents[1]:raise ValueError('请将完整发布包放入安装目录后执行')
    STATE.mkdir(parents=True,exist_ok=True,mode=0o700)
    if not (ROOT/'.env').exists():
        run(['docker','pull','postgres:17-alpine']);image=run(['docker','image','inspect','postgres:17-alpine','--format','{{index .RepoDigests 0}}']).decode().strip()
        saveenv({'POSTGRES_PASSWORD':secrets.token_hex(24),'POSTGRES_IMAGE':image,'JW_IMAGE':'jianwei-media:'+(ROOT/'VERSION').read_text().strip(),'JW_LIBRARY':str(LEGACY/'runtime/media/jianwei'),'JW_LEGACY_MEDIA':str(LEGACY/'runtime/media')})
    env=environ()
    for variable,reference in [('OPENLIST_IMAGE','openlistteam/openlist:v4.2.10'),('QBIT_IMAGE','lscr.io/linuxserver/qbittorrent:5.3.1')]:
        if variable not in env:
            run(['docker','pull',reference]);env[variable]=run(['docker','image','inspect',reference,'--format','{{index .RepoDigests 0}}']).decode().strip()
    env.setdefault('OPENLIST_ADMIN_PASSWORD',secrets.token_urlsafe(32))
    saveenv(env)
    transfer_directory()
    for name in ['qbittorrent','data/downloads']:
        p=ROOT/'runtime'/name;p.mkdir(parents=True,exist_ok=True);os.chown(p,10004,10004);p.chmod(0o700)
    for p in [ROOT/'runtime/data',LEGACY/'runtime/media/jianwei']:
        p.mkdir(parents=True,exist_ok=True);os.chown(p,10004,10004)
    (LEGACY/'runtime/media/jianwei').chmod(0o755)
    prepare_control()
    unit='[Unit]\nDescription=Jianwei verified host manager\nWants=docker.service\nAfter=docker.service network-online.target\nStartLimitIntervalSec=0\n[Service]\nExecStart=/usr/bin/python3 '+str(ROOT/'scripts/manager.py')+' serve\nRestart=on-failure\nRestartSec=5s\nUMask=0077\nNoNewPrivileges=true\n[Install]\nWantedBy=multi-user.target\n'
    pathlib.Path('/etc/systemd/system/jianwei-manager.service').write_text(unit)
    pathlib.Path('/etc/systemd/system/jianwei-media-backup.service').write_text('[Unit]\nDescription=Jianwei encrypted data backup\nAfter=docker.service\n[Service]\nType=oneshot\nUMask=0077\nExecStart=/bin/sh '+str(ROOT/'scripts/backup-daily.sh')+'\n')
    pathlib.Path('/etc/systemd/system/jianwei-media-backup.timer').write_text('[Unit]\nDescription=Jianwei daily encrypted backup\n[Timer]\nOnCalendar=*-*-* 04:40:00 Asia/Shanghai\nRandomizedDelaySec=10m\nPersistent=true\n[Install]\nWantedBy=timers.target\n')
    run(['systemctl','daemon-reload']);run(['systemctl','enable','--now','jianwei-manager.service','jianwei-media-backup.timer'])
    install_recovery()
    dc('up','-d');health();progress('installed',version=(ROOT/'VERSION').read_text().strip())
if __name__=='__main__':
    os.umask(0o077)
    if os.geteuid()!=0:raise SystemExit('Run as root')
    action=sys.argv[1]
    if action=='serve':
        prepare_control()
        try:install_recovery()
        except Exception as error:write('recovery-warning.json',{'at':int(time.time()),'error':type(error).__name__,'message':'本机恢复监测尚未安装，请检查已验证发布包和主机日志'})
        SOCKET.unlink(missing_ok=True)
        threading.Thread(target=scheduled,daemon=True).start()
        threading.Thread(target=recover_leases,daemon=True).start()
        with Server(str(SOCKET),Handler) as server:
            os.chown(SOCKET,0,10004);SOCKET.chmod(0o660);server.serve_forever()
    elif action=='install':install()
    elif action=='uninstall':
        disable();run(['systemctl','disable','--now','jianwei-media-recovery.timer']);run(['systemctl','stop','jianwei-media-recovery.service']);dc('down');run(['systemctl','disable','--now','jianwei-manager.service','jianwei-media-backup.timer']);print('服务已卸载，数据库、媒体、备份和密钥均保留。')
    else:print(json.dumps(execute(action,{})))
