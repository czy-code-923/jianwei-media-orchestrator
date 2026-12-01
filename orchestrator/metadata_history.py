"""有界的 SSD 资料恢复；不修改媒体、原生 ID 或观看数据。"""
import json
import re
import uuid
from pathlib import Path
from fastapi import Depends,HTTPException
from pydantic import BaseModel,Field
from . import db,config,media
from .security import digest,local_path
from .records import tracked


def directory(identity):
    return config.ROOT/'metadata'/digest(media.asset_key(identity))


def read(path):
    path=local_path(path,[config.ROOT/'metadata'])
    if path.stat().st_size>4*1024*1024:raise HTTPException(413,'历史元数据过大')
    raw=path.read_bytes()
    return raw,json.loads(raw)


def history(identity):
    root=directory(identity);current=root/'metadata.json'
    if not current.exists():return {'current_sha256':'','items':[]}
    with media.metadata_guard(identity):
        raw,_=read(current)
        items=[]
        for path in sorted((root/'history').glob('*.json'),reverse=True)[:20]:
            if not re.fullmatch(r'\d{1,24}\.json',path.name):continue
            _,data=read(path)
            poster=path.with_suffix('.jpg')
            items.append({'version':path.name,'title':data.get('_title') or data.get('title') or data.get('name',''),
                          'overview':str(data.get('overview') or '')[:400],'created_at':path.stat().st_mtime,
                          'poster_saved':poster.is_file() and not poster.is_symlink()})
    return {'current_sha256':digest(raw.decode('utf-8')),'items':items}


@tracked('metadata_restore')
def restore(identity,version,expected):
    if not re.fullmatch(r'\d{1,24}\.json',version):raise HTTPException(400,'无效历史版本')
    root=directory(identity)
    with media.metadata_guard(identity):
        raw,_=read(root/'metadata.json')
        if digest(raw.decode('utf-8'))!=expected:raise HTTPException(409,'资料已变化，请重新打开历史版本后再恢复')
        selected,data=read(root/'history'/version)
        if media.asset_key(data.get('_identity',{}))!=media.asset_key(identity):raise HTTPException(409,'历史资料身份与当前资源不一致，请先确认资料编号')
        poster=root/'history'/Path(version).with_suffix('.jpg').name
        poster_bytes=None
        if poster.exists():
            poster=local_path(poster,[config.ROOT/'metadata'])
            if poster.stat().st_size>8*1024*1024:raise HTTPException(413,'历史海报过大')
            poster_bytes=poster.read_bytes()
        undo=media.snapshot_metadata(root)
        if poster_bytes is not None:media.atomic_write(root/'poster.jpg',poster_bytes)
        media.atomic_write(root/'metadata.json',selected)
        db.audit('metadata_restore','已恢复 SSD 元数据历史版本；当前版本已另存，可再次恢复',
                 media.asset_key(identity),{'version':version,'undo_version':undo,'poster_restored':poster_bytes is not None})
    return {'ok':True,'title':data.get('_title',''),'undo_version':undo,'poster_restored':poster_bytes is not None,
            'message':'SSD 资料已恢复，原版本已另存。可按需重刮入库；不会移动影片或改变观看数据。'}


class Restore(BaseModel):
    version:str=Field(pattern=r'^\d{1,24}\.json$')
    current_sha256:str=Field(pattern=r'^[a-f0-9]{64}$')


def install(app,admin):
    def resource(rid):
        with db.tx() as c:row=c.execute('SELECT identity FROM resources WHERE id=%s',(rid,)).fetchone()
        if not row or not row['identity'].get('media_id'):raise HTTPException(404,'资源尚未确认资料身份')
        return row['identity']

    @app.get('/api/resources/{rid}/metadata-history',dependencies=[Depends(admin)])
    def versions(rid:uuid.UUID):return history(resource(rid))

    @app.post('/api/resources/{rid}/metadata-restore',dependencies=[Depends(admin)])
    def recover(rid:uuid.UUID,body:Restore):
        try:return restore(resource(rid),body.version,body.current_sha256)
        except FileNotFoundError:raise HTTPException(404,'所选历史版本不存在')
