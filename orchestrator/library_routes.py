"""Longest directory-boundary route wins; private libraries remain private."""
import uuid
from fastapi import Depends,HTTPException
from pydantic import BaseModel,Field
from . import db,config
from .security import cloud_path,GuardError


def rules():return db.setting('library_folder_routes',[])


def for_resource(resource):
    cid=str(resource.get('connector_id') or '');path=resource['path']
    matches=[r for r in rules() if r['account_id']==cid and (path==r['path'] or path.startswith(r['path'].rstrip('/')+'/'))]
    return max(matches,key=lambda r:len(r['path'])) if matches else None


def identity(resource,value):
    route=for_resource(resource)
    return value|{'library_id':route['library_id'],'library_route_id':route['id']} if route else value


def require_active(resource):
    from .adapters import Deferred
    route=for_resource(resource)
    if route and (not route.get('enabled',True) or route['library_id'] in db.setting('paused_library_ids',[])):
        raise Deferred('专属媒体库已停用，保留目录绑定且不回退公共库；启用后继续',retry_after=3600)


def owned_paths(row,catalog=None):
    from pathlib import PurePosixPath
    catalog=db.setting('library_catalog_live',[]) if catalog is None else catalog
    others=[PurePosixPath(p) for other in catalog if other['id']!=row['id'] for p in other.get('paths',[])]
    return [p for p in row.get('paths',[]) if p.startswith('/media/jianwei/') and '..' not in p.split('/') and not any(PurePosixPath(p).is_relative_to(other) or other.is_relative_to(PurePosixPath(p)) for other in others)]


def target(identity):
    from .adapters import Deferred
    lid=identity.get('library_id')
    if not lid:return None
    if str(lid) in db.setting('paused_library_ids',[]):raise Deferred('目标专属媒体库已停用，未入库或回退公共分类',retry_after=3600)
    route=next((r for r in rules() if r['id']==identity.get('library_route_id')),None)
    if route and not route.get('enabled',True):raise Deferred('专属目录入库规则已停用，未回退公共分类',retry_after=3600)
    row=next((r for r in db.setting('library_catalog_live',[]) if r['id']==str(lid)),None)
    if not row:raise Deferred('专属入库媒体库已移除，请修改文件夹绑定；未回退公共分类库',retry_after=900)
    expected={'movie':'movies','tv':'tvshows','music':'music'}.get(identity.get('media_type'))
    if row.get('type') and row['type']!=expected:raise Deferred('专属媒体库类型与资料不符，请检查文件夹绑定',retry_after=900)
    paths=owned_paths(row)
    if not paths:raise Deferred('专属媒体库需要与其他库不重叠的媒体管家SSD目录，请检查目录绑定',retry_after=900)
    return row|{'paths':paths}


class Route(BaseModel):
    id:uuid.UUID=Field(default_factory=uuid.uuid4)
    account_id:uuid.UUID
    path:str=Field(max_length=2048)
    library_id:str=Field(min_length=1,max_length=128,pattern=r'^[A-Za-z0-9_-]+$')
    enabled:bool=True

class Routes(BaseModel):
    items:list[Route]=Field(default_factory=list,max_length=100)
    paused_library_ids:list[str]|None=Field(default=None,max_length=100)


def install(app,admin):
    @app.get('/api/libraries/folder-routes',dependencies=[Depends(admin)])
    def view():return {'items':rules(),'libraries':db.setting('library_catalog_live',[]),'paused_library_ids':db.setting('paused_library_ids',[]),'presets':db.setting('dedicated_library_presets',[])}
    @app.post('/api/libraries/{lid}/ssd-directory',dependencies=[Depends(admin)])
    def prepare_directory(lid:str):
        import re
        from pathlib import Path
        from .adapters import Emby
        from . import libraries
        if not re.fullmatch(r'[A-Za-z0-9_-]{1,128}',lid):raise HTTPException(400,'媒体库编号无效')
        rows=db.connectors('emby')
        if not rows:raise HTTPException(409,'请先连接Emby')
        emby=Emby(rows[0]);catalog=libraries.record_catalog(emby.api('GET','/Library/VirtualFolders').json())
        selected=next((x for x in catalog if x['id']==lid),None)
        if not selected:raise HTTPException(404,'媒体库已移除')
        owned=next(iter(owned_paths(selected,catalog)),None)
        if owned:return {'ok':True,'path':owned,'message':'已有媒体管家SSD目录，未重复添加'}
        path='/media/jianwei/dedicated/'+lid
        (config.ROOT/'library/dedicated'/lid).mkdir(parents=True,exist_ok=True)
        emby.api('POST','/Library/VirtualFolders/Paths',json={'Id':lid,'Path':path,'RefreshLibrary':False})
        catalog=libraries.record_catalog(emby.api('GET','/Library/VirtualFolders').json())
        if not any(x['id']==lid and path in x['paths'] for x in catalog):raise HTTPException(409,'Emby尚未确认SSD目录，请刷新核对；未修改资源')
        db.audit('dedicated_library_directory','给指定媒体库添加独立SSD入库目录；原有目录和用户权限保持',lid)
        return {'ok':True,'path':path,'message':'专属SSD目录已就绪，可保存文件夹规则'}

    @app.put('/api/libraries/folder-routes',dependencies=[Depends(admin)])
    def save(body:Routes):
        accounts={str(r['id']):r for r in db.connectors('openlist',False)};values=[];seen=set()
        for r in body.items:
            account=accounts.get(str(r.account_id))
            if not account:raise HTTPException(409,'网盘账号已移除，请刷新')
            try:path=cloud_path(r.path,account['config']['root'])
            except GuardError as e:raise HTTPException(400,str(e)) from e
            key=(str(r.account_id),path)
            if key in seen:raise HTTPException(400,'同一账号文件夹不能重复绑定')
            seen.add(key)
            selected=next((l for l in db.setting('library_catalog_live',[]) if l['id']==r.library_id),None)
            if not selected:raise HTTPException(409,'目标媒体库已移除，请刷新')
            if not owned_paths(selected):raise HTTPException(409,'请先给专属媒体库添加与其他库不重叠的SSD目录，例如 /media/jianwei/dedicated/'+r.library_id+'；不会将Emby直接绑定到网盘')
            values.append(r.model_dump(mode='json')|{'path':path})
        if body.paused_library_ids is not None:
            known={x['id'] for x in db.setting('library_catalog_live',[])}
            if any(x not in known for x in body.paused_library_ids):raise HTTPException(409,'暂停名单包含已移除媒体库，请刷新')
        with db.tx() as c:
            from psycopg.types.json import Jsonb
            settings={'library_folder_routes':values}
            if body.paused_library_ids is not None:settings['paused_library_ids']=list(dict.fromkeys(body.paused_library_ids))
            for key,value in settings.items():c.execute('INSERT INTO settings(key,value) VALUES(%s,%s) ON CONFLICT(key) DO UPDATE SET value=excluded.value,updated_at=now()',(key,Jsonb(value)))
            db.audit('library_folder_routes','专属文件夹入库绑定与入库开关已保存；不扩大观看权限',conn=c)
        return {'ok':True}


def apply_job(job):
    if job['context'].get('organized'):return job['identity']
    entries=job['context'].get('files',[]);routes=[for_resource({'connector_id':e.get('connector_id'),'path':e['path']}) for e in entries]
    destinations={r['library_id'] if r else '' for r in routes}
    if len(destinations)>1:
        from .adapters import Deferred
        raise Deferred('同一入库任务跨越不同专属媒体库，请分开处理；未自动合并到公共库',retry_after=900)
    if not routes or not routes[0]:return job['identity']
    result=job['identity']|{'library_id':routes[0]['library_id'],'library_route_id':routes[0]['id']}
    target(result)
    from psycopg.types.json import Jsonb
    with db.tx() as c:
        c.execute('UPDATE jobs SET identity=%s WHERE id=%s',(Jsonb(result),job['id']))
        for e in entries:
            if e.get('id'):c.execute('UPDATE resources SET identity=identity||%s WHERE id=%s',(Jsonb({k:result[k] for k in ('library_id','library_route_id')}),e['id']))
    job['identity'].update(result)
    return result
