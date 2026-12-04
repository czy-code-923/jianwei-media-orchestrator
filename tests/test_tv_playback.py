import uuid,tomllib
from pathlib import Path
import pytest
from fastapi import HTTPException
from psycopg.types.json import Jsonb
from orchestrator import adapters,api,cloud,cloud_checks,config,db,drive_capabilities,tv_playback,workflow
from orchestrator.security import seal,GuardError
from test_workflow import isolated

def setup(monkeypatch,driver='UC'):
    rows=[]
    for name,root,kind in [('cookie','/cookie',driver),('tv','/tv',{'UC':'UCTV','Quark':'QuarkTV'}[driver])]:
        cfg={'root':root,'driver':kind,'url':'http://openlist:5244','managed_cloud':True,'allow_private':True,'provider_capabilities':{'only_proxy':kind=='UC'},'read_only':name=='tv'}
        with db.tx() as c:rows.append(c.execute('INSERT INTO connectors(id,kind,name,enabled,config,secret) VALUES(%s,\'openlist\',%s,true,%s,%s) RETURNING *',(uuid.uuid4(),name,Jsonb(cfg),seal({'token':'fixture-token'}))).fetchone())
    class Control:
        def __enter__(self):return self
        def __exit__(self,*a):pass
        def storages(self):return [{'mount_path':'/tv','status':'work'}]
    monkeypatch.setattr(cloud,'Control',Control)
    calls=[]
    def json(self,method,path,**kw):
        calls.append((self.row['id'],path,kw['json']['path']))
        return {'code':200,'data':{'size':123,'url':'https://example.com/media.mkv'}}
    monkeypatch.setattr(adapters.OpenList,'json',json)
    monkeypatch.setattr(cloud_checks,'http_probe',lambda *a,**k:{'direct_link':True,'range':True,'head':True,'size':123})
    monkeypatch.setattr(adapters,'endpoint',lambda *a:None)
    return *rows,calls

def test_tv_pair_keeps_cookie_for_writes_and_one_logical_slot_pool(monkeypatch):
    parent,tv,calls=setup(monkeypatch)
    result=tv_playback.bind(parent['id'],tv_playback.Pair(playback_id=tv['id'],path='/video.mkv',confirm_same_account=True))
    assert result['direct_link'] and calls==[(parent['id'],'/api/fs/get','/cookie/video.mkv'),(parent['id'],'/api/fs/link','/tv/video.mkv')]
    with db.tx() as c:
        parent=c.execute('SELECT * FROM connectors WHERE id=%s',(parent['id'],)).fetchone()
        child=c.execute('SELECT * FROM connectors WHERE id=%s',(tv['id'],)).fetchone()
        assert not child['enabled'] and child['config']['playback_helper_for']==str(parent['id'])
        assert c.execute('SELECT count(*) AS n FROM resources').fetchone()['n']==0
    assert not parent['config']['stream_proxy_enabled']
    assert parent['health']['playback_probes']['playback']['state']=='passed'
    assert drive_capabilities.present(child,native={'status':'work'})['state']=='helper'
    assert adapters.OpenList(parent).path('/cookie/video.mkv')=='/cookie/video.mkv'
    assert tv_playback.playback_path(parent['config'],'/cookie/video.mkv')=='/tv/video.mkv'
    assert drive_capabilities.present(parent,native={'status':'work'})['state']=='direct'

def test_mismatch_or_missing_anonymous_range_never_enables_pair(monkeypatch):
    parent,tv,calls=setup(monkeypatch)
    monkeypatch.setattr(cloud_checks,'http_probe',lambda *a,**k:{'direct_link':True,'range':True,'head':True,'size':124})
    with pytest.raises(HTTPException):tv_playback.bind(parent['id'],tv_playback.Pair(playback_id=tv['id'],path='/video.mkv',confirm_same_account=True))
    with db.tx() as c:assert not c.execute('SELECT config FROM connectors WHERE id=%s',(parent['id'],)).fetchone()['config'].get('tv_playback_root')

def test_active_playback_blocks_rebinding(monkeypatch):
    parent,tv,calls=setup(monkeypatch)
    with db.tx() as c:c.execute("INSERT INTO playback_leases(connector_id,item_id,viewer,state,expires_at) VALUES(%s,'item','viewer','playing',now()+interval '1 minute')",(parent['id'],))
    with pytest.raises(HTTPException) as e:tv_playback.bind(parent['id'],tv_playback.Pair(playback_id=tv['id'],path='/video.mkv',confirm_same_account=True))
    assert e.value.status_code==409

def test_mount_boundary_and_brand_are_enforced(monkeypatch):
    parent,tv,calls=setup(monkeypatch)
    with pytest.raises(HTTPException):tv_playback.bind(parent['id'],tv_playback.Pair(playback_id=tv['id'],path='/video.mkv'))
    with pytest.raises(GuardError):tv_playback.playback_path(parent['config']|{'tv_playback_id':str(tv['id']),'tv_playback_driver':'UCTV','tv_playback_root':'/tv'},'/else/video.mkv')
    with db.tx() as c:c.execute("UPDATE connectors SET config=config||'{\"driver\":\"QuarkTV\"}' WHERE id=%s",(tv['id'],))
    with pytest.raises(HTTPException):tv_playback.bind(parent['id'],tv_playback.Pair(playback_id=tv['id'],path='/video.mkv',confirm_same_account=True))

def test_release_version_fields_match():
    root=Path(__file__).parents[1]
    assert (root/'VERSION').read_text().strip()==tomllib.loads((root/'pyproject.toml').read_text())['project']['version']==config.VERSION


def test_paired_card_uses_current_parent_proof_without_overwriting_history(monkeypatch):
    parent,tv,_=setup(monkeypatch)
    tv_playback.bind(parent['id'],tv_playback.Pair(playback_id=tv['id'],path='/video.mkv',confirm_same_account=True))
    with db.tx() as c:
        c.execute('UPDATE connectors SET health=%s WHERE id=%s',(Jsonb({'playback_probes':{'playback':{'state':'failed','head':False}}}),tv['id']))
    monkeypatch.setattr(cloud.Control,'drivers',lambda self:{},raising=False)
    result=drive_capabilities.snapshot()
    child=next(x for x in result['items'] if x['id']==str(tv['id']))
    assert child['playback']['proof_account']=='cookie'
    assert child['playback']['probes']['playback']['state']=='passed'
    with db.tx() as c:assert c.execute('SELECT health FROM connectors WHERE id=%s',(tv['id'],)).fetchone()['health']['playback_probes']['playback']['state']=='failed'
