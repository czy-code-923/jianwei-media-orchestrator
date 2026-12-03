import json,uuid
from orchestrator import api,cloud,driver_auth
from test_workflow import isolated

def test_expired_tv_ticket_is_replaced_without_immediately_consuming_new_qr(monkeypatch):
    cid=str(uuid.uuid4());state={'row':{'id':1,'mount_path':'/uc-tv','driver':'UCTV','status':'expired authorization code','addition':json.dumps({'query_token':'expired','refresh_token':'invalid','device_id':'keep-device'})}}
    calls=[]
    class Control:
        def __enter__(self):return self
        def __exit__(self,*a):pass
        def drivers(self):return {'UCTV':{}}
        def storages(self):return [state['row']]
        def call(self,*args,**kw):
            addition=json.loads(kw['json']['addition']);assert addition['query_token']==addition['refresh_token']=='' and addition['device_id']=='keep-device'
            calls.append(args);state['row']=state['row']|{'status':'data:image/jpeg;base64,'+'A'*64,'addition':json.dumps(addition|{'query_token':'fresh-ticket'})}
            from orchestrator.adapters import UpstreamError
            raise UpstreamError('driver init deliberately returns QR',500)
    monkeypatch.setattr(cloud,'Control',Control)
    monkeypatch.setattr(cloud,'save',lambda *args:{'connector_id':cid,'stage':'authorization_required','message':'old ticket expired'})
    monkeypatch.setattr(cloud,'snapshot',lambda rows:None)
    start=next(r.endpoint for r in api.app.routes if getattr(r,'path','')=='/api/cloud/auth/driver/start')
    result=start(driver_auth.Start(driver='UCTV',name='test',mount_path='/uc-tv',accept_driver_exchange=True))
    assert result['state']=='waiting' and result['image'].startswith('data:image/jpeg') and len(calls)==1


def test_restore_continues_past_persisted_pending_login_without_losing_snapshot(monkeypatch):
    from orchestrator import db
    from orchestrator.security import seal,unseal
    from orchestrator.adapters import UpstreamError
    saved=[{'mount_path':'/awaiting-login','driver':'PikPak','addition':'{}'}, {'mount_path':'/healthy-drive','driver':'Quark','addition':'{}'}]
    db.save_setting('openlist_admin',seal({'password':'fixture','token':'fixture-token'}))
    db.save_setting('cloud_storages',seal({'items':saved}));rows=[];actions=[]
    class Control:
        creds={'token':'fixture-token'}
        def __enter__(self):return self
        def __exit__(self,*args):pass
        def storages(self):return rows.copy()
        def call(self,method,path,**kwargs):
            actions.append(path)
            if path=='storage/create':
                row=kwargs['json'];rows.append(row|{'status':'work' if row['driver']=='Quark' else 'authorization required'})
                if row['driver']=='PikPak':raise UpstreamError('provider login requires attention')
    monkeypatch.setattr(cloud,'Control',Control)
    cloud.reconcile()
    assert actions==['storage/create','storage/create','setting/save']
    restored=unseal(db.setting('cloud_storages'))['items']
    assert len(restored)==2 and {r['mount_path'] for r in restored}=={r['mount_path'] for r in saved}
