"""网盘文件移动核对：只使用供应商稳定编号/强散列，不凭文件名合并。"""
import uuid
from pathlib import PurePosixPath
from psycopg.types.json import Jsonb
from . import db,media

def fingerprint(entry):
    hashes=entry.get('hash_info') or {}
    if isinstance(hashes,str):
        try:hashes=__import__('json').loads(hashes)
        except ValueError:hashes={}
    hashes={k.lower():v for k,v in hashes.items()}
    sha=str(hashes.get('sha1') or hashes.get('sha256') or entry.get('sha1') or '').lower()
    if not __import__('re').fullmatch(r'[a-f0-9]{40}|[a-f0-9]{64}',sha):sha=''
    return str(entry.get('id') or entry.get('file_id') or ''),sha

def observed(c,row,path,entry):
    from .security import digest
    if c.execute('SELECT 1 FROM resource_suppressions WHERE key=%s',(digest(str(row['id'])+'\0'+path),)).fetchone():return
    fid,sha=fingerprint(entry);size=int(entry.get('size') or 0)
    prior=c.execute('SELECT * FROM resources WHERE connector_id=%s AND path=%s',(row['id'],path)).fetchone()
    if (not prior or not prior['emby_item_id']) and (fid or sha):
        matches=c.execute("SELECT * FROM resources WHERE connector_id=%s AND size=%s AND retired_at IS NULL AND id<>%s AND ((%s<>'' AND provider_file_id=%s) OR (%s<>'' AND provider_hash=%s AND missing_since IS NOT NULL)) LIMIT 2",(row['id'],size,prior['id'] if prior else uuid.UUID(int=0),fid,fid,sha,sha)).fetchall()
        busy=prior and (c.execute("SELECT 1 FROM jobs WHERE state NOT IN ('completed','cancelled','failed') AND context::text LIKE %s LIMIT 1",('%'+str(prior['id'])+'%',)).fetchone() or c.execute('SELECT 1 FROM replica_tasks WHERE source_id=%s LIMIT 1',(prior['id'],)).fetchone())
        if len(matches)==1 and not busy:
            if prior:c.execute('DELETE FROM resources WHERE id=%s',(prior['id'],))
            prior=matches[0]
            c.execute('UPDATE resources SET path=%s,missing_since=NULL,available=true,mapping_version=mapping_version+1 WHERE id=%s',(path,prior['id']))
            c.execute('DELETE FROM link_cache WHERE connector_id=%s',(row['id'],))
            db.audit('resource_moved','已按供应商编号或强散列恢复移动文件映射，原生媒体 ID 保留',prior['id'],conn=c)
    identity=media.episode_number(PurePosixPath(path).name)
    if prior:
        if prior['size']!=size or sha and prior['provider_hash'] and sha!=prior['provider_hash']:
            # A replaced path is new content, never an already verified movie.
            # Do not rewrite/delete the remote file or silently retain old art.
            c.execute("UPDATE resources SET verified_at=NULL,emby_item_id='',emby_source_id='',mapping_version=mapping_version+1,labels=(labels-'automation_snapshot')||%s WHERE id=%s",(Jsonb({'content_changed':True,'previous_emby_item_id':prior['emby_item_id'],'recognition':{'state':'manual','reason':'同路径文件大小或强散列已变化，旧播放映射已隔离；请核实身份后重新入库'}}),prior['id']))
            c.execute('DELETE FROM link_cache WHERE connector_id=%s',(row['id'],))
            db.audit('resource_content_changed','同路径文件内容变化，保留原文件并隔离旧播放映射，需重新核实',prior['id'],conn=c)
        c.execute("UPDATE resources SET size=%s,available=(retired_at IS NULL),missing_since=NULL,last_seen_at=now(),provider_file_id=CASE WHEN %s<>'' THEN %s ELSE provider_file_id END,provider_hash=CASE WHEN %s<>'' THEN %s ELSE provider_hash END,updated_at=now() WHERE id=%s",(size,fid,fid,sha,sha,prior['id']))
        if prior['labels'].get('mapping_quarantine') and prior['size']==size and (not prior['provider_hash'] or prior['provider_hash']==sha):
            # Restore the exact local mapping after a trustworthy incremental
            # observation; the worker will still verify before serving it.
            c.execute("""INSERT INTO resource_repairs(resource_id,context) VALUES(%s,'{"applied":true}')
              ON CONFLICT(resource_id) DO UPDATE SET state='queued',context=excluded.context,next_run=now(),error=''""",(prior['id'],))
        return
    from .indexer import infer_identity
    ident=infer_identity(path)
    key=media.asset_key(ident) if ident else 'unmatched:'+__import__('hashlib').sha256(path.encode()).hexdigest()
    c.execute('INSERT INTO resources(id,asset_key,connector_id,path,size,identity,labels,provider_file_id,provider_hash,last_seen_at) VALUES(%s,%s,%s,%s,%s,%s,%s,%s,%s,now()) ON CONFLICT DO NOTHING',
              (uuid.uuid4(),key,row['id'],path,size,Jsonb(ident or {}),Jsonb(media.quality(path)),fid,sha))

def missing(c,connector,directory,started):
    # Only a fully successful directory snapshot can mark a child as missing.
    c.execute("UPDATE resources SET missing_since=coalesce(missing_since,now()) WHERE connector_id=%s AND last_seen_at<%s AND left(path,length(%s)+1)=%s||'/' AND position('/' in substring(path from length(%s)+2))=0 AND retired_at IS NULL",(connector,started,directory,directory,directory))
    # Missing resources leave the routing pool after the configured grace;
    # upstream errors never call this routine and never erase source files.
    from . import db
    c.execute("UPDATE resources SET available=false,mapping_version=mapping_version+1 WHERE connector_id=%s AND available AND missing_since<now()-%s*interval '1 hour'",(connector,int(db.system()['missing_grace_hours'])))
    from . import path_repair
    for row in c.execute("SELECT id FROM resources WHERE connector_id=%s AND missing_since IS NOT NULL AND last_seen_at<%s AND left(path,length(%s)+1)=%s||'/' AND position('/' in substring(path from length(%s)+2))=0 AND emby_item_id<>'' AND retired_at IS NULL LIMIT 20",(connector,started,directory,directory,directory)).fetchall():
        path_repair.enqueue(row,conn=c)
