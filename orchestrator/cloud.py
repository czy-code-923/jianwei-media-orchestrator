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
        r=self.http.post('/api/auth/login',json={'username':'admin','password':self.creds['password']})
        data=self.unwrap(r)
        self.http.headers['Authorization']=data['token']
        return self

    def __exit__(self,*args):
        self.http.close()

    def unwrap(self,response):
        response.raise_for_status()
        data=response.json()
        if data.get('code')!=200:
            raise UpstreamError('网盘驱动操作失败，请检查授权或挂载状态',int(data.get('code',500)))
        return data.get('data')

    def call(self,method,path,**kwargs):
        return self.unwrap(self.http.request(method,'/api/admin/'+path,**kwargs))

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
                    ctl.call('POST','storage/create',json=data)
            # A stable token is reinstalled after the ephemeral driver restarts.
            ctl.call('POST','setting/save',json=[{'key':'token','value':ctl.creds['token']}])
            rows=ctl.storages()
            if rows:
                snapshot(rows)

def available():
    with Control() as ctl:
        drivers=ctl.drivers()
        rows=ctl.storages()
    return {'drivers':drivers,'accounts':[{'id':x['id'],'mount_path':x['mount_path'],'driver':x['driver'],'status':x.get('status',''),'disabled':x.get('disabled',False)} for x in rows]}

def save(body):
    mount=cloud_path(body['mount_path'])
    if mount=='/' or len(mount)>100:
        raise ValueError('每个账号使用独立挂载目录，例如 /115-main')
    with db.tx() as c:
        c.execute('SELECT pg_advisory_xact_lock(67922102)')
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
            for f in drivers[driver].get('additional',[]):
                if f['name'] not in addition and f.get('default')!='':addition[f['name']]=f['default']
            data={'mount_path':mount,'driver':driver,'addition':json.dumps(addition),'cache_expiration':360,'web_proxy':False,'webdav_policy':'302_redirect','disable_index':True,'remark':body.get('name','')[:100]}
            if old:data['id']=old['id']
            # Persist intent before driver mutation so a crash cannot lose secrets.
            saved=[x for x in rows if x['mount_path']!=mount]+[data]
            snapshot(saved)
            ctl.call('POST','storage/update' if old else 'storage/create',json=data)
            rows=ctl.storages();snapshot(rows)
            row=next(x for x in rows if x['mount_path']==mount)
            cid=uuid.uuid5(uuid.NAMESPACE_URL,'jianwei-openlist:'+mount)
            cfg={'url':'http://openlist:5244','allow_private':True,'root':mount,'driver':driver,'interval_seconds':5,'concurrency':1,'redirect_compatible':False,'provider_capabilities':drivers[driver]['config']}
            c.execute('INSERT INTO connectors(id,kind,name,enabled,config,secret) VALUES(%s,%s,%s,false,%s,%s) ON CONFLICT(id) DO UPDATE SET name=excluded.name,config=excluded.config,secret=excluded.secret,failures=0,circuit_until=NULL',(cid,'openlist',body.get('name') or mount,Jsonb(cfg),seal({'token':ctl.creds['token']})))
            db.audit('cloud_config','网盘账号已保存；连接测试通过后启用索引',cid,conn=c)
    return {'ok':True,'connector_id':str(cid),'status':row.get('status','')}
