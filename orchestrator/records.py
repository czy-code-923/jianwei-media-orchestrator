"""媒体处理记录和有界过期数据回收，不删除媒体或元数据文件。"""
import uuid
from functools import wraps
from psycopg.types.json import Jsonb
from . import db
from .security import redacted_error

def tracked(kind):
    def decorate(fn):
        @wraps(fn)
        def call(*args,**kwargs):
            first=args[0] if args else {}
            title=first.get('title','') if isinstance(first,dict) else ''
            if kind=='scrape' and len(args)>1:title=args[1]
            job_id=first.get('id') if kind=='organize' else None
            oid=uuid.uuid4()
            cached=False
            if kind=='scrape' and not kwargs.get('force',False):
                from . import config,media
                from .security import digest
                cached=(config.ROOT/'metadata'/digest(media.asset_key(first))/'metadata.json').is_file()
            with db.tx() as c:c.execute("INSERT INTO media_operations(id,kind,title,job_id,state) VALUES(%s,%s,%s,%s,'running')",(oid,kind,title or '媒体资料',job_id))
            try:
                result=fn(*args,**kwargs)
                details={'force':bool(kwargs.get('force',False)),'cache_hit':cached}
                if kind=='organize':details.update(files=len(args[1]),size=sum(x.get('size',0) for x in args[1]))
                with db.tx() as c:c.execute('UPDATE media_operations SET state=%s,details=%s,updated_at=now() WHERE id=%s',('skipped' if cached else 'completed',Jsonb(details),oid))
                return result
            except Exception as e:
                with db.tx() as c:c.execute("UPDATE media_operations SET state='failed',error=%s,updated_at=now() WHERE id=%s",(redacted_error(e),oid))
                raise
        return call
    return decorate

def maintain():
    with db.tx() as c:
        c.execute('DELETE FROM sessions WHERE expires_at<now()')
        c.execute('DELETE FROM recovery_codes WHERE expires_at<now()')
        c.execute('DELETE FROM mirror_demands WHERE expires_at<now()')
        c.execute("DELETE FROM rate_limits WHERE reset_at<now()-interval '1 day'")
        c.execute('DELETE FROM link_cache WHERE expires_at<now()')
        c.execute('DELETE FROM playback_demands WHERE expires_at<now()')
        c.execute('DELETE FROM account_task_waiters WHERE expires_at<now()')
        c.execute('DELETE FROM operation_leases WHERE expires_at<now()')
        c.execute('DELETE FROM search_results WHERE expires_at<now()')
        c.execute("DELETE FROM account_leases WHERE expires_at<now()-interval '1 day'")
        c.execute("DELETE FROM playback_leases WHERE expires_at<now()-interval '1 day'")
        c.execute("DELETE FROM playback_starts WHERE created_at<now()-interval '1 day'")
