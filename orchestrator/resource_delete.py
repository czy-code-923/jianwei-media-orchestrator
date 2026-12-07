"""Durable deletion of selected media and exclusive metadata, never whole drives."""
import json,shutil,time,uuid
from pathlib import Path
from fastapi import Depends,HTTPException
from pydantic import BaseModel
from psycopg.types.json import Jsonb
from . import db,config,media
from .adapters import OpenList,UpstreamError
from .security import seal,unseal,digest,local_path,cloud_path,redacted_error

class Delete(BaseModel):
    confirm_name:str
    all_copies:bool=True

def install(app,admin):
    @app.post('/api/resources/{rid}/delete',dependencies=[Depends(admin)])
    def submit(rid:uuid.UUID,body:Delete):
        with db.tx() as c:
            row=c.execute('SELECT * FROM resources WHERE id=%s FOR UPDATE',(rid,)).fetchone()
            if not row:raise HTTPException(404,'资源不存在或已删除')
            if body.confirm_name!=Path(row['path']).name:raise HTTPException(400,'请输入完整文件名确认永久删除')
            group=c.execute('SELECT * FROM resources WHERE id=%s OR (%s AND asset_key=%s AND emby_item_id=%s AND emby_source_id=%s)',(rid,body.all_copies and bool(row['emby_item_id']),row['asset_key'],row['emby_item_id'],row['emby_source_id'])).fetchall()
            ids=[r['id'] for r in group];keys=[r['asset_key'] for r in group]
            if c.execute("SELECT 1 FROM jobs WHERE asset_key=ANY(%s) AND state NOT IN ('completed','cancelled','failed','blocked') LIMIT 1",(keys,)).fetchone():raise HTTPException(409,'资源仍有活动任务，请先取消或等待任务结束')
            if c.execute("SELECT 1 FROM replica_tasks WHERE source_id=ANY(%s) AND state NOT IN ('completed','failed','expired') LIMIT 1",(ids,)).fetchone():raise HTTPException(409,'副本仍在复制，请先等待完成')
            pending=c.execute("SELECT id FROM resource_deletions WHERE resource_id=%s AND state<>'completed'",(rid,)).fetchone()
            if pending:return {'ok':True,'id':str(pending['id'])}
            token=uuid.uuid4();plan=json.loads(json.dumps(group,default=str))
            c.execute('INSERT INTO resource_deletions(id,resource_id,secret) VALUES(%s,%s,%s)',(token,rid,seal({'resources':plan})))
            c.execute('UPDATE resources SET available=false,retired_at=now(),mapping_version=mapping_version+1 WHERE id=ANY(%s)',(ids,))
            c.execute('DELETE FROM link_cache WHERE connector_id=ANY(%s)',([r['connector_id'] for r in group if r['connector_id']],))
            db.audit('resource_delete','已确认永久删除资源、映射及独占资料；共用资料在无引用后清理',token,{'copies':len(ids)},conn=c)
        return {'ok':True,'id':str(token),'message':'删除已排队，后台逐项删除并保留处理结果'}
    @app.get('/api/resources/deletions/list',dependencies=[Depends(admin)])
    def status():
        with db.tx() as c:return {'items':c.execute('SELECT id,resource_id,state,error,updated_at FROM resource_deletions ORDER BY updated_at DESC LIMIT 30').fetchall()}

def absent(cloud,path):
    try:return cloud.stat(path)
    except UpstreamError as error:
        if error.status==404:return None
        parent,name=path.rsplit('/',1);listing=cloud.call('list',{'path':parent,'page':1,'per_page':100,'refresh':True}) or {}
        entries=listing.get('content') or []
        if not isinstance(entries,list) or type(listing.get('total')) is not int or listing['total']!=len(entries) or any(e.get('name')==name for e in entries):raise error
        return None

def remove_exclusive_sidecars(mapping):
    """Remove only images named for this file; keep season/series artwork."""
    path=Path(mapping);removed=[]
    with db.tx() as c:records=c.execute("SELECT labels->'subtitles' AS sidecars FROM resources WHERE labels->>'library_path'=%s",(mapping,)).fetchall()
    for record in records:
        for item in (record['sidecars'] or {}).values():
            p=Path(item['local_path'])
            if p.parent==path.parent and p.is_file():local_path(p,[config.ROOT/'library']).unlink();removed.append(p.name)
    for suffix in ('.jpg','.jpeg','.png','.webp','-thumb.jpg','-thumb.png','-landscape.jpg','-poster.jpg'):
        image=path.with_name(path.stem+suffix)
        if image.is_file():
            local_path(image,[config.ROOT/'library']).unlink();removed.append(image.name)
    return removed

def perform(task):
    from .adapters import adapter
    plan=unseal(task['secret']);rows=plan['resources'];ids=[uuid.UUID(r['id']) for r in rows]
    with db.tx() as c:
        if c.execute('SELECT 1 FROM playback_leases WHERE item_id=ANY(%s) AND expires_at>now() LIMIT 1',([r['emby_item_id'] for r in rows if r['emby_item_id']],)).fetchone():raise UpstreamError('仍有活动播放，等待播放结束后删除',retry_after=180)
    accounts={str(r['id']):r for r in db.connectors('openlist')}
    for resource in rows:
        if resource['id']==plan.get('absent_primary'):
            pass  # Confirmed external deletion: never touch a recycled primary.
        elif resource['connector_id']:
            account=accounts.get(resource['connector_id'])
            if not account:raise UpstreamError('删除目标账号未启用，请先恢复连接')
            cloud=OpenList(account);path=cloud_path(resource['path'],account['config']['root']);info=absent(cloud,path)
            if info:
                if info.get('is_dir') or int(info.get('size',-1))!=resource['size']:raise UpstreamError('文件发生变化，已停止永久删除，请管理员核对',permanent=True)
                cloud.call('remove',{'dir':path.rsplit('/',1)[0],'names':[path.rsplit('/',1)[1]]})
                if absent(cloud,path):raise UpstreamError('等待网盘确认删除完成',retry_after=30)
        else:
            path=Path(resource['path'])
            if path.exists():local_path(path,[config.ROOT/'downloads',config.ROOT/'library',config.ROOT/'staging']).unlink()
        mapping=resource['labels'].get('library_path')
        with db.tx() as c:
            shared_mapping=c.execute("SELECT 1 FROM resources WHERE NOT(id=ANY(%s)) AND ((%s<>'' AND emby_item_id=%s AND emby_source_id=%s) OR labels->>'library_path'=%s) LIMIT 1",(ids,resource['emby_item_id'],resource['emby_item_id'],resource['emby_source_id'],mapping or '/none')).fetchone()
        if mapping and not shared_mapping:
            remove_exclusive_sidecars(mapping)
            with db.tx() as c:
                latest=c.execute('SELECT labels FROM resources WHERE id=%s',(uuid.UUID(resource['id']),)).fetchone()
            quarantined=(latest or {}).get('labels',{}).get('mapping_quarantine')
            if quarantined:
                q=local_path(quarantined,[config.ROOT/'quarantine'],exists=False)
                if q.is_file():q.unlink()
            for path in (Path(mapping),Path(mapping).with_suffix('.nfo')):
                if path.exists():local_path(path,[config.ROOT/'library']).unlink()
            folder=Path(mapping).parent
            for parent in ((folder,folder.parent) if folder.name.startswith('Season ') else (folder,)):
                if not parent.is_relative_to(config.ROOT/'library') or parent==config.ROOT/'library':continue
                manifest=parent/'resource-manifest.json'
                if manifest.is_file():
                    data=json.loads(manifest.read_text(encoding='utf-8'));data['files']=[f for f in data.get('files',[]) if f.get('id') not in {r['id'] for r in rows}]
                    if data['files']:media.atomic_write(manifest,json.dumps(data,ensure_ascii=False).encode())
                    else:manifest.unlink()
                if not list(parent.rglob('*.strm')) and not any(p.suffix.lower() in media.VIDEO for p in parent.rglob('*') if p.is_file()):
                    # Only metadata in this known organized media folder.
                    for path in list(parent.rglob('*')):
                        if path.is_file() and path.suffix.lower() in ('.jpg','.png','.nfo','.json'):local_path(path,[config.ROOT/'library']).unlink()
        with db.tx() as c:
            shared=c.execute('SELECT 1 FROM resources WHERE asset_key=%s AND NOT(id=ANY(%s)) LIMIT 1',(resource['asset_key'],ids)).fetchone()
        if not shared:
            directory=config.ROOT/'metadata'/digest(media.asset_key(resource['identity']))
            if directory.is_dir():shutil.rmtree(local_path(directory,[config.ROOT/'metadata'],exists=False))
    emby_rows=db.connectors('emby')
    if emby_rows:
        emby=adapter(emby_rows[0]);changed=[r['labels'].get('library_path','').replace(str(config.ROOT/'library'),'/media/jianwei') for r in rows if r['labels'].get('library_path')]
        if changed:emby.api('POST','/Library/Media/Updated',json={'Updates':[{'Path':p,'UpdateType':'Deleted'} for p in changed]})
    with db.tx() as c:
        exclusive=[r['asset_key'] for r in rows if not c.execute('SELECT 1 FROM resources WHERE asset_key=%s AND NOT(id=ANY(%s)) LIMIT 1',(r['asset_key'],ids)).fetchone()]
        oldjobs=c.execute("SELECT * FROM jobs WHERE asset_key=ANY(%s) AND state IN ('completed','cancelled','failed','blocked')",(exclusive,)).fetchall()
    for job in oldjobs:
        for account in db.connectors('qbittorrent'):
            qb=adapter(account)
            for torrent in qb.find('jw-'+str(job['id'])):
                qb.stop(torrent['hash']);qb.api('POST','torrents/delete',data={'hashes':torrent['hash'],'deleteFiles':'false'})
        for file in job['context'].get('files',[]):
            for key in ('source','staging'):
                path=Path(file.get(key) or '/nonexistent')
                if path.is_file():local_path(path,[config.ROOT/'downloads'/str(job['id']),config.ROOT/'staging'/str(job['id'])]).unlink()
    with db.tx() as c:
        for resource in rows:
            key=digest(str(resource['connector_id'])+'\0'+resource['path'])
            c.execute('INSERT INTO resource_suppressions(key) VALUES(%s) ON CONFLICT DO NOTHING',(key,))
        jids=[j['id'] for j in oldjobs]
        c.execute('DELETE FROM notification_outbox WHERE job_id=ANY(%s)',(jids,));c.execute('DELETE FROM outbox WHERE job_id=ANY(%s)',(jids,));c.execute('DELETE FROM cleanup_receipts WHERE job_id=ANY(%s)',(jids,))
        c.execute('UPDATE requests SET job_id=NULL WHERE job_id=ANY(%s)',(jids,));c.execute('DELETE FROM feed_entries WHERE job_id=ANY(%s)',(jids,));c.execute('DELETE FROM jobs WHERE id=ANY(%s)',(jids,))
        c.execute('DELETE FROM media_operations WHERE job_id=ANY(%s)',(jids+ids,))
        c.execute('DELETE FROM remote_delete_receipts WHERE resource_id=ANY(%s)',(ids,))
        c.execute("DELETE FROM replica_tasks WHERE source_id=ANY(%s) OR context->>'resource_id'=ANY(%s)",(ids,[str(x) for x in ids]))
        c.execute('DELETE FROM resources WHERE id=ANY(%s)',(ids,))
        c.execute("UPDATE resource_deletions SET state='completed',secret='',error='',updated_at=now() WHERE id=%s",(task['id'],))
        db.audit('resource_deleted','资源文件、独占元数据及映射已永久删除；共享资料与最小审计保留',task['id'],conn=c)

def one():
    with db.tx() as c:
        task=c.execute("SELECT * FROM resource_deletions WHERE state='pending' AND next_run<=now() AND (lease_until IS NULL OR lease_until<now()) ORDER BY next_run FOR UPDATE SKIP LOCKED LIMIT 1").fetchone()
        if not task:return False
        c.execute("UPDATE resource_deletions SET lease_until=now()+interval '10 minutes' WHERE id=%s",(task['id'],))
    try:perform(task)
    except Exception as e:
        with db.tx() as c:c.execute("UPDATE resource_deletions SET state=%s,error=%s,next_run=now()+interval '5 minutes',attempts=attempts+1 WHERE id=%s",('failed' if getattr(e,'permanent',False) else 'pending',redacted_error(e),task['id']))
    finally:
        with db.tx() as c:c.execute('UPDATE resource_deletions SET lease_until=NULL WHERE id=%s',(task['id'],))
    return True
