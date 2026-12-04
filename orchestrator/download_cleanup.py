"""Delete only explicitly disposable, verified local download copies."""
import time
from pathlib import Path
from psycopg.types.json import Jsonb
from . import db,config
from .security import local_path
from .adapters import OpenList,Deferred

def one_file(job,entry):
    source=entry.get('source')
    if not source or not Path(source).exists():return 'absent'
    # PT payloads stay separate from upload staging. Turning seeding off does
    # not implicitly waive tracker rules or the retain-seeding policy.
    if job['context'].get('seeding'):
        from .seed_sources import effective
        return 'retained_seeding_source' if any(effective(job).values()) else 'pending_torrent_cleanup'
    if job['policy'].get('retain_seeding',True):return 'retained_seeding_source'
    path=local_path(source,[config.ROOT/'downloads'])
    owned=config.ROOT/'downloads'/str(job['id'])
    if not path.is_relative_to(owned):return 'retained_external_source'
    info=path.stat()
    if info.st_nlink!=1:return 'retained_hardlink'
    if time.time()-info.st_mtime<30:raise Deferred('源文件尚未稳定，延后清理',retry_after=60)
    with db.tx() as c:r=c.execute('SELECT * FROM resources WHERE id=%s AND available AND verified_at IS NOT NULL',(entry['id'],)).fetchone()
    if not r or not r['emby_item_id'] or r['size']!=info.st_size:return 'retained_unverified_source'
    if not Path(r['labels'].get('library_path','')).is_file() or not Path(r['labels'].get('metadata_path','')).is_dir():return 'retained_missing_metadata'
    account=next((x for x in db.connectors('openlist') if x['id']==r['connector_id']),None)
    if not account:return 'retained_unavailable_cloud'
    remote=OpenList(account).stat(r['path'])
    if remote.get('is_dir') or int(remote.get('size',-1))!=info.st_size:return 'retained_cloud_mismatch'
    proof={'size':info.st_size,'mtime_ns':info.st_mtime_ns,'inode':info.st_ino,'device':info.st_dev,'resource_id':str(r['id']),'remote_verified':True,'disposable_non_pt_source':True}
    with db.tx() as c:c.execute("INSERT INTO cleanup_receipts(job_id,path,proof) VALUES(%s,%s,%s) ON CONFLICT(job_id,path) DO UPDATE SET proof=excluded.proof",(job['id'],str(path),Jsonb(proof)))
    latest=path.stat()
    if (latest.st_ino,latest.st_dev,latest.st_size,latest.st_mtime_ns,latest.st_nlink)!=(info.st_ino,info.st_dev,info.st_size,info.st_mtime_ns,1):raise Deferred('本地源文件发生变化，保留并稍后核实',retry_after=60)
    path.unlink()
    with db.tx() as c:
        c.execute("UPDATE cleanup_receipts SET state='deleted',completed_at=now() WHERE job_id=%s AND path=%s",(job['id'],str(path)))
        db.audit('download_cleanup','上传、原生入库和本地资料均已核实，已清理明确允许丢弃的非PT下载副本',job['id'],conn=c)
    try:path.parent.rmdir()
    except OSError:pass
    return 'deleted'
