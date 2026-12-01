"""Repair native item references after a library reclassification, by identity/path."""
import time
from pathlib import Path
from psycopg.types.json import Jsonb
from . import db,media
from .adapters import adapter

def repair(resource,emby):
    current=emby.api('GET','/Items',params={'Ids':resource['emby_item_id'],'Fields':'Path,MediaSources','Limit':1}).json().get('Items',[])
    if current and (not current[0].get('MediaSources') or any(s.get('Id')==resource['emby_source_id'] for s in current[0]['MediaSources'])):return False
    found=current or emby.find(resource['identity']);local=resource['labels'].get('library_path','').replace('/data/library','/media/jianwei')
    exact=[x for x in found if x.get('Path')==local] if local else []
    if not exact:
        exact=[x for x in found if Path(x.get('Path','')).stem==Path(resource['path']).stem]
    if len(exact)!=1:return False
    item=exact[0];sources=item.get('MediaSources') or []
    source=next((s for s in sources if str(resource['id']) in s.get('Path','')),sources[0] if len(sources)==1 else None)
    if not source or not source.get('Id'):return False
    with db.tx() as c:
        c.execute('UPDATE resources SET emby_item_id=%s,emby_source_id=%s,mapping_version=mapping_version+1 WHERE emby_item_id=%s AND emby_source_id=%s',(str(item['Id']),str(source['Id']),resource['emby_item_id'],resource['emby_source_id']))
        c.execute('DELETE FROM link_cache')
        db.audit('mapping_repaired','媒体库调整后，已按资料身份、季集和保存路径重新关联原生媒体及等价副本',resource['id'],conn=c)
    return True

def one():
    rows=db.connectors('emby')
    if not rows:return False
    checks=db.setting('mapping_checks',{})
    with db.tx() as c:resources=c.execute("SELECT * FROM resources WHERE available AND retired_at IS NULL AND emby_item_id<>'' AND identity ? 'media_id' ORDER BY updated_at LIMIT 1000").fetchall()
    resource=next((r for r in resources if time.time()-checks.get(str(r['id']),0)>600),None)
    if not resource:return False
    repair(resource,adapter(rows[0]));checks[str(resource['id'])]=int(time.time());db.save_setting('mapping_checks',checks)
    return True
