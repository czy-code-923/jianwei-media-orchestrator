"""OpenList driver control. Cloud credentials are encrypted in PostgreSQL.

The managed OpenList data directory is a tmpfs. Periodic encrypted snapshots
retain provider token refreshes; no provider credentials are sent to the UI.
"""
import json
import uuid
import httpx
from psycopg.types.json import Jsonb
from . import db
from .security import seal, unseal, cloud_path
from .adapters import UpstreamError

def credentials():
    data=unseal(db.setting('openlist_admin',''))
    if not data.get('password'):
        raise UpstreamError('尚未安装托管网盘驱动服务',permanent=True)
    return data

class Control:
    def __enter__(self):
        self.creds=credentials()
        self.http=httpx.Client(base_url='http://openlist:5244',timeout=45,trust_env=False,follow_redirects=False)
        if self.creds.get('token'):self.http.headers['Authorization']=self.creds['token']
        else:self.login()
        return self

    def login(self):
        data=self.unwrap(self.http.post('/api/auth/login',json={'username':'admin','password':self.creds['password']}))
        self.http.headers['Authorization']=data['token']

    def __exit__(self,*args):
        self.http.close()

    def unwrap(self,response):
        response.raise_for_status()
        data=response.json()
        if data.get('code')!=200:
            raise UpstreamError('网盘驱动操作失败，请检查授权或挂载状态',int(data.get('code',500)))
        return data.get('data')

    def call(self,method,path,**kwargs):
        response=self.http.request(method,'/api/admin/'+path,**kwargs)
        if response.status_code==401 or response.status_code==200 and response.json().get('code')==401:
            self.login();response=self.http.request(method,'/api/admin/'+path,**kwargs)
        return self.unwrap(response)

    def storages(self):
        data=self.call('GET','storage/list',params={'page':1,'per_page':1000})
        return data.get('content',[]) if isinstance(data,dict) else (data or [])

    def drivers(self):
        return self.call('GET','driver/list')

def snapshot(rows):
    # Provider errors/status are not credentials; never return addition to UI.
    kept=[{k:v for k,v in row.items() if k not in ('modified','status')} for row in rows]
    db.save_setting('cloud_storages',seal({'items':kept}))

def reconcile():
    if not db.setting('openlist_admin'):
        return
    # Prevent simultaneous restore/create and snapshots across API and worker.
    with db.tx() as c:
        if not c.execute('SELECT pg_try_advisory_xact_lock(67922102) AS ok').fetchone()['ok']:
            return
        with Control() as ctl:
            rows=ctl.storages()
            saved=unseal(db.setting('cloud_storages','')).get('items',[]) if db.setting('cloud_storages') else []
            existing={x['mount_path'] for x in rows}
            for row in saved:
                if row['mount_path'] not in existing:
                    data={k:v for k,v in row.items() if k not in ('id','disabled')}
                    try:ctl.call('POST','storage/create',json=data)
                    except UpstreamError:
                        # A pending QR or rate-limited login is persisted even
                        # when Init returns an error. Do not prevent restoring
                        # unrelated healthy accounts or discard their secrets.
                        if not any(x['mount_path']==row['mount_path'] and x['driver']==row['driver'] for x in ctl.storages()):raise
            # A stable token is reinstalled after the ephemeral driver restarts.
            ctl.call('POST','setting/save',json=[{'key':'token','value':ctl.creds['token']}])
            rows=ctl.storages()
            if rows:
                snapshot(rows)

def available():
    from .cloud_login import auth_schema
    from .drive_capabilities import declaration
    with Control() as ctl:
        drivers=ctl.drivers()
        rows=ctl.storages()
    drivers={name:value|{'auth_schema':auth_schema(value,driver=name),'capability':declaration(name,value)} for name,value in drivers.items()}
    return {'drivers':drivers,'accounts':[{'id':x['id'],'mount_path':x['mount_path'],'driver':x['driver'],'status':('可用' if x.get('status')=='work' else '需要检查授权或挂载'),'disabled':x.get('disabled',False)} for x in rows]}

def save(body):
    mount=cloud_path(body['mount_path'])
    if mount=='/' or len(mount)>100:
        raise ValueError('每个账号使用独立挂载目录，例如 /115-main')
    with db.tx() as c:
        c.execute('SELECT pg_advisory_xact_lock(67922102)')
        removing=c.execute("SELECT 1 FROM connectors WHERE kind='openlist' AND config->>'root'=%s AND config->>'deleting'='true'",(mount,)).fetchone()
        if removing:raise ValueError('账号正在移除，请先完成移除流程，再重新接入')
        with Control() as ctl:
            drivers=ctl.drivers()
            driver=body['driver']
            if driver not in drivers:
                raise ValueError('未知网盘驱动')
            rows=ctl.storages()
            old=next((x for x in rows if x['mount_path']==mount),None)
            if old and old['driver']!=driver:
                raise ValueError('已有账号不可更换驱动类型')
            addition=json.loads(old.get('addition') or '{}') if old else {}
            allowed={x['name'] for x in drivers[driver].get('additional',[])}
            incoming=body.get('addition',{})
            if not set(incoming)<=allowed:
                raise ValueError('包含驱动未声明的字段')
            addition.update({k:v for k,v in incoming.items() if v!=''})
            if incoming.get('cookie') and 'qrcode_token' in allowed:addition['qrcode_token']=''
            elif incoming.get('qrcode_token') and 'cookie' in allowed:addition['cookie']=''
            for f in drivers[driver].get('additional',[]):
                if f['name'] not in addition and f.get('default')!='':addition[f['name']]=f['default']
                if f['name'] in addition and f['type'] in ('number','float'):
                    addition[f['name']]=int(addition[f['name']]) if f['type']=='number' else float(addition[f['name']])
                if f['name'] in addition and f['type']=='bool' and isinstance(addition[f['name']],str):
                    addition[f['name']]=addition[f['name']].lower() in ('true','1')
            if driver=='115 Cloud' and addition.get('qrcode_source') in ('linux','windows','mac'):
                addition['qrcode_source']='web'
            if driver=='115 Cloud' and not (addition.get('cookie') or addition.get('qrcode_token')):
                raise ValueError('115 账号需要扫码结果或登录 Cookie；OpenList 管理令牌不是 115 登录凭据')
            proxy_only=bool(drivers[driver]['config'].get('only_proxy'))
            existing_connector=c.execute("SELECT id,config,enabled FROM connectors WHERE kind='openlist' AND config->>'root'=%s",(mount,)).fetchone()
            use_proxy=proxy_only or bool(existing_connector and existing_connector['config'].get('stream_proxy_enabled'))
            data=({k:v for k,v in old.items() if k not in ('status','modified','disabled')} if old else {})|{'mount_path':mount,'driver':driver,'addition':json.dumps(addition),'cache_expiration':360,'web_proxy':use_proxy,'webdav_policy':'native_proxy' if proxy_only else '302_redirect','disable_index':True,'remark':body.get('name','')[:100]}
            if old:data['id']=old['id']
            # Persist intent before driver mutation so a crash cannot lose secrets.
            saved=[x for x in rows if x['mount_path']!=mount]+[data]
            snapshot(saved)
            try:ctl.call('POST','storage/update' if old else 'storage/create',json=data)
            except UpstreamError:
                # OpenList can persist a storage even when driver initialization
                # fails. Keep that visible account rather than losing the result.
                if not any(x['mount_path']==mount for x in ctl.storages()):raise
            rows=ctl.storages();snapshot(rows)
            row=next(x for x in rows if x['mount_path']==mount)
            existing_connector=c.execute("SELECT id,config,enabled FROM connectors WHERE kind='openlist' AND config->>'root'=%s",(mount,)).fetchone()
            cid=existing_connector['id'] if existing_connector else uuid.uuid5(uuid.NAMESPACE_URL,'jianwei-openlist:'+mount)
            cfg=(existing_connector['config'] if existing_connector else {})|{'url':'http://openlist:5244','allow_private':True,'root':mount,'driver':driver,'provider_capabilities':drivers[driver]['config'],'managed_cloud':True,'setup_stage':'mounted','deleted':False}
            cfg['read_only']=driver in ('QuarkTV','UCTV') or bool(drivers[driver]['config'].get('read_only'))
            from .scheduling import defaults
            cfg=defaults(cfg)
            if proxy_only and not cfg.get('tv_playback_id'):cfg['redirect_compatible']=False
            cfg.setdefault('redirect_compatible',False)
            c.execute('INSERT INTO connectors(id,kind,name,enabled,config,secret) VALUES(%s,%s,%s,false,%s,%s) ON CONFLICT(id) DO UPDATE SET name=excluded.name,config=excluded.config,secret=excluded.secret,failures=0,circuit_until=NULL',(cid,'openlist',body.get('name') or mount,Jsonb(cfg),seal({'token':ctl.creds['token']})))
            db.audit('cloud_config','网盘账号已保存；连接测试通过后启用索引',cid,conn=c)
    from .adapters import OpenList
    from .security import redacted_error
    try:
        if row.get('status')!='work':raise UpstreamError('驱动尚未完成授权，请更新对应网盘登录信息',permanent=True)
        with db.tx() as c:probe=c.execute("UPDATE connectors SET enabled=CASE WHEN config ? 'playback_helper_for' THEN false ELSE true END WHERE id=%s AND COALESCE(config->>'deleting','false')<>'true' AND COALESCE(config->>'deleted','false')<>'true' RETURNING *",(cid,)).fetchone()
        if not probe:raise ValueError('账号已进入移除流程，不再启用')
        tested=OpenList(probe).test()
        with db.tx() as c:
            c.execute("UPDATE connectors SET config=config||%s,health=%s,last_test=now() WHERE id=%s",(Jsonb({'setup_stage':'ready'}),Jsonb(tested),cid))
        return {'ok':True,'connector_id':str(cid),'stage':'ready','message':'授权已保存，挂载与目录验证通过，账号已启用'}
    except Exception as error:
        with db.tx() as c:
            c.execute("UPDATE connectors SET enabled=false,health=%s,last_test=now(),config=config||%s WHERE id=%s",(Jsonb({'ok':False,'message':redacted_error(error)}),Jsonb({'setup_stage':'authorization_required'}),cid))
        return {'ok':True,'connector_id':str(cid),'stage':'authorization_required','message':'挂载已保存，目录验证未通过；请在该账号卡片更新授权，不必重新添加账号'}

def sync_stream_proxy(cid,enabled):
    """A /p URL only works when the mounted driver permits native proxying."""
    with db.tx() as c:
        c.execute('SELECT pg_advisory_xact_lock(67922102)')
        row=c.execute("SELECT config FROM connectors WHERE id=%s AND kind='openlist' FOR UPDATE",(cid,)).fetchone()
        if not row:raise ValueError('网盘账号不存在')
        cfg=row['config']
        if cfg.get('deleting') or cfg.get('deleted'):raise ValueError('网盘账号正在移除')
        if not cfg.get('managed_cloud'):return {'external':True,'message':'外部OpenList需在原管理页允许此挂载的Web代理，再执行代理验证。'}
        with Control() as ctl:
            old=next((r for r in ctl.storages() if r['mount_path']==cfg['root']),None)
            if not old:raise ValueError('托管挂载不存在，请先修复授权')
            data={k:v for k,v in old.items() if k not in ('status','modified','disabled')}
            data['web_proxy']=bool(enabled or cfg.get('provider_capabilities',{}).get('only_proxy'))
            ctl.call('POST','storage/update',json=data)
            snapshot(ctl.storages())
        c.execute('UPDATE connectors SET config=config||%s WHERE id=%s',(Jsonb({'stream_proxy_enabled':enabled}),cid))
        c.execute('DELETE FROM link_cache WHERE connector_id=%s',(cid,))
    return {'external':False,'message':'挂载原生代理能力已同步；媒体管家仍按账号开关鉴权和限额。'}
