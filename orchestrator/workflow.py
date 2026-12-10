import json
import random
import shutil
import socket
import threading
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path
from psycopg.types.json import Jsonb
from . import config, db, media
from .adapters import adapter, UpstreamError, Deferred, OpenList
from .security import local_path, redacted_error, safe_name, seal

TERMINAL={'completed','failed','cancelled','blocked'}
STAGE={'searching':'searching','downloading':'downloading','uploading':'importing','verifying':'importing','importing':'importing','completed':'completed','failed':'failed'}
LABEL={'searching':'正在检索本地库与多源资源','downloading':'下载中，保留保种源','uploading':'待上传 / 上传中','verifying':'校验中，尚未删除本地','importing':'元数据整理与增量入库','completed':'已核实 Emby 入库','failed':'任务失败，请查看媒体管家'}

def create_job(title, identity, policy=None, conn=None,resource_id=None,hold_for_dispatch=False):
    if not media.valid_identity(identity):raise ValueError('需要有效且独立的影视或音乐资料身份')
    if not identity.get('media_id') or identity.get('source') not in ('tmdb','tvdb','musicbrainz','local_music'):
        raise ValueError('需要确认 TMDB/TVDB 编号')
    if identity.get('media_type') not in ('movie','tv','series','music'):
        raise ValueError('媒体类型必须是 movie 或 tv')
    ident=dict(identity)
    ident['media_type']=ident['media_type'] if ident['media_type'] in ('movie','music') else 'tv'
    if ident['media_type']=='tv':
        ident['season']=int(ident.get('season') or 0)
        if not 0<=ident['season']<=1000:
            raise ValueError('季数超出范围')
        if ident.get('episode') is not None:
            if not ident['season']:raise ValueError('绑定集数时必须指定季数')
            ident['episode']=int(ident['episode'])
            if not 1<=ident['episode']<=10000:
                raise ValueError('集数超出范围')
        if ident.get('episode_start') or ident.get('episode_end'):
            low=int(ident.get('episode_start') or 1);high=int(ident.get('episode_end') or low)
            if not ident['season'] or not 1<=low<=high<=10000 or high-low>=2000:raise ValueError('合集需明确季数和有效集数范围，一次最多2000集')
            ident.update(episode_start=low,episode_end=high)
    key=media.asset_key(ident)+(('@resource:'+str(uuid.UUID(str(resource_id)))) if resource_id else '')
    def save(c):
        c.execute('SELECT pg_advisory_xact_lock(hashtextextended(%s,0))',(key,))
        old=c.execute('SELECT * FROM jobs WHERE asset_key=%s ORDER BY generation DESC LIMIT 1',(key,)).fetchone()
        if old and old['state'] not in ('failed','cancelled') and not (old['state']=='completed' and (policy or {}).get('upgrade')):
            return old
        ident_id=uuid.uuid4()
        generation=old['generation']+1 if old else 1
        p=config.DEFAULT_POLICY | db.setting('policy',{}) | (policy or {})
        if (policy or {}).get('site_ids') and 'source_mode' not in policy:p['source_mode']='only'
        from .sources import normalize
        p=normalize(p)
        if p.get('primary_account'):p['account_ids']=[p['primary_account']]
        context={'dispatch_hold':True,'_resume_state':'searching'} if hold_for_dispatch else {}
        return c.execute('INSERT INTO jobs(id,asset_key,generation,title,identity,policy,state,context) VALUES(%s,%s,%s,%s,%s,%s,%s,%s) RETURNING *',
                         (ident_id,key,generation,title[:250],Jsonb(ident),Jsonb(p),'blocked' if hold_for_dispatch else 'searching',Jsonb(context))).fetchone()
    if conn:
        return save(conn)
    with db.tx() as c:
        return save(c)

def emit(c, job, state, progress, note):
    if state not in STAGE:
        return
    for request in c.execute("SELECT * FROM requests WHERE job_id=%s AND status IN ('accepted','downloading') FOR UPDATE",(job['id'],)).fetchall():
        seq=request['sequence']+1
        stage=STAGE[state]
        if state=='searching' and job['context'].get('dispatch_hold') and 'waiting' in db.setting('sync_worker_stages',[]):stage='waiting'
        if state=='failed' and job.get('cancel_requested') and 'cancelled' in db.setting('sync_worker_stages',[]):stage='cancelled'
        payload={'job_id':str(job['id']),'event_id':str(uuid.uuid4()),'sequence':seq,'stage':stage,
                 'progress':progress,'note':note[:1500],'media_item_id':job['context'].get('emby_id','')}
        c.execute('INSERT INTO outbox(id,require_key,job_id,sequence,payload) VALUES(%s,%s,%s,%s,%s)',
                   (uuid.UUID(payload['event_id']),request['require_key'],job['id'],seq,Jsonb(payload)))
        c.execute('UPDATE requests SET sequence=%s WHERE require_key=%s',(seq,request['require_key']))

def transition(job, state, progress, context=None, wait=1):
    job['context']=context if context is not None else job['context']
    with db.tx() as c:
        fresh=c.execute('SELECT * FROM jobs WHERE id=%s FOR UPDATE',(job['id'],)).fetchone()
        if fresh['cancel_requested'] or fresh['lease_owner']!=job.get('lease_owner'):
            raise Deferred('任务已取消或租约已移交',retry_after=30)
        c.execute("UPDATE jobs SET state=%s,progress=%s,context=%s,attempt=0,last_error='',next_run=now()+%s*interval '1 second',updated_at=now() WHERE id=%s",(state,progress,Jsonb(job['context']),wait,job['id']))
        emit(c,job,state,progress,LABEL.get(state,state))
        if state=='completed':
            from . import notifications
            notifications.enqueue(c,job)
            c.execute("UPDATE feed_entries SET state='completed',error='' WHERE job_id=%s",(job['id'],))
        db.audit('task',LABEL.get(state,state),job['id'],{'state':state,'progress':progress},conn=c)

def claim(owner,manual_only=False):
    with db.tx() as c:
        row=c.execute("SELECT * FROM jobs WHERE (state NOT IN ('completed','failed','cancelled','blocked') OR (state='blocked' AND cancel_requested)) AND next_run<=now() AND (NOT %s OR context->>'manual_run'='true' OR cancel_requested) AND (lease_until IS NULL OR lease_until<now()) ORDER BY (context ? 'dian_feed_id' AND EXISTS(SELECT 1 FROM feed_entries e WHERE e.feed_id::text=jobs.context->>'dian_feed_id' AND e.state='completed') AND NOT EXISTS(SELECT 1 FROM feed_entries e WHERE e.feed_id::text=jobs.context->>'dian_feed_id' AND e.state IN ('pending','transferring','importing'))) DESC,(context->>'manual_run'='true') DESC NULLS LAST,(context->>'share_origin'='true') DESC NULLS LAST,(policy ? '_subscription_id') DESC,(context->>'dedup_dependency'='true') DESC NULLS LAST,next_run,created_at FOR UPDATE SKIP LOCKED LIMIT 1",(manual_only,)).fetchone()
        if not row:
            return None
        return c.execute("UPDATE jobs SET lease_owner=%s,lease_until=now()+interval '120 seconds' WHERE id=%s RETURNING *",(owner,row['id'])).fetchone()

def heartbeat(job, stop):
    while not stop.wait(25):
        try:
            with db.tx() as c:
                c.execute("UPDATE jobs SET lease_until=now()+interval '120 seconds' WHERE id=%s AND lease_owner=%s",(job['id'],job['lease_owner']))
        except Exception:
            pass  # 租约失效后 transition 会再次验证所有权。

def step(job):
    with db.tx() as c:
        if c.execute("SELECT 1 FROM download_deletions WHERE job_id=%s AND state IN ('queued','detached')",(job['id'],)).fetchone():raise Deferred('本地源处理正在执行，任务等待安全完成',retry_after=30)
    if job['cancel_requested']:
        stop_owned_download(job)
        with db.tx() as c:
            c.execute("UPDATE jobs SET state='cancelled',updated_at=now() WHERE id=%s",(job['id'],))
            emit(c,job,'failed',job['progress'],'管理员已取消执行；已下载文件和网盘资源保留')
        return
    identity=job['identity']
    ctx=job['context']
    if ctx.get('manual_attached') and not ctx.get('download_stopped'):
        stop_owned_download(job)
        ctx['download_stopped']=True
    emby_rows=db.connectors('emby')
    if not emby_rows:
        raise UpstreamError('请先配置 Emby 连接',permanent=True)
    emby=adapter(emby_rows[0])
    if job['state']=='searching':
        found=emby.find(identity)
        upgrade_pending=bool(job['policy'].get('upgrade'))
        if upgrade_pending and job['policy'].get('_subscription_id'):
            from . import subscription_plan
            with db.tx() as c:versions=subscription_plan.mapped_versions(c,identity)
            # A feed child or manual import may have already satisfied this
            # upgrade. Verify that mapped file below before completing parent.
            if subscription_plan.sufficient(versions,job['policy']):upgrade_pending=False
        # 电影已有时验证实际文件或已核实的资源映射，避免幽灵条目被报为完成。
        if not upgrade_pending and (identity['media_type'] in ('movie','music') or identity.get('episode')) and found:
            item=found[0]
            path=item.get('Path','')
            mapped=False
            with db.tx() as c:
                mapped=c.execute('SELECT * FROM resources WHERE emby_item_id=%s AND available AND verified_at IS NOT NULL LIMIT 1',(str(item['Id']),)).fetchone()
            if mapped and mapped['connector_id']:
                account=next((a for a in db.connectors('openlist') if a['id']==mapped['connector_id']),None)
                if not account:mapped=None
                else:
                    check=OpenList(account).stat(mapped['path'])
                    if check.get('is_dir') or int(check.get('size',-1))!=mapped['size']:mapped=None
            local=Path('/legacy-media')/path.removeprefix('/media/') if path.startswith('/media/') else None
            if mapped or (local and local.is_file() and local.suffix.lower() in media.VIDEO and local.stat().st_size>0):
                parent=emby.find(identity | {'episode':None}) if identity.get('episode') else found
                ctx['emby_id']=str(parent[0]['Id']) if parent else str(item['Id'])
                if mapped and job['policy'].get('secondary_accounts'):
                    ctx['files']=[resource_entry(mapped)]
                    from . import replicas
                    replicas.plan_job(job|{'context':ctx})
                transition(job,'completed',100,ctx)
                return
        meta=media.metadata(identity,job['title'])
        ctx['expected']=sorted(media.expected_episodes(meta,identity))
        if identity['media_type']=='tv' and not identity.get('episode') and not job['policy'].get('collection_only') and meta.get('status') in ('Returning Series','In Production','Planned'):
            sid=uuid.uuid5(uuid.NAMESPACE_URL,'jianwei-auto-follow:'+media.asset_key(identity))
            with db.tx() as c:
                c.execute('INSERT INTO subscriptions(id,title,identity,policy,enabled) VALUES(%s,%s,%s,%s,true) ON CONFLICT DO NOTHING',(sid,job['title'],Jsonb(identity),Jsonb(job['policy']|{'start_episode':1})))
        if identity['media_type']=='tv' and not ctx['expected']:
            raise UpstreamError('缺少完整季集资料，需指定单集或补全资料',permanent=True)
        with db.tx() as c:
            existing=c.execute("SELECT * FROM resources WHERE available AND identity->>'source'=%s AND identity->>'media_id'=%s AND identity->>'media_type'=%s ORDER BY verified_at DESC NULLS LAST",(identity['source'],str(identity['media_id']),identity['media_type'])).fetchall()
        if existing and not upgrade_pending:
            chosen=[]
            for resource in existing:
                ep=media.episode_number(Path(resource['path']).name)
                if identity['media_type']=='tv' and (not ep or (identity.get('season') and ep[0]!=identity['season'])):
                    continue
                if identity.get('episode') and media.episode_number(Path(resource['path']).name)!=(identity['season'],identity['episode']):
                    continue
                if resource['connector_id']:
                    row=next((x for x in db.connectors('openlist') if x['id']==resource['connector_id']),None)
                    if row:
                        info=OpenList(row).stat(resource['path'])
                        if int(info.get('size',-1))==resource['size']:
                            chosen.append(resource_entry(resource))
                else:
                    p=local_path(resource['path'],[config.ROOT/'downloads',config.ROOT/'library'])
                    if p.stat().st_size==resource['size']:
                        chosen.append(resource_entry(resource))
            chosen=select_files(chosen,identity,ctx['expected'],job['policy'].get('quality','1080p'))
            if chosen and coverage(chosen,identity,ctx['expected']):
                ctx['files']=chosen
                transition(job,'verifying',70,ctx)
                return
        if ctx.get('manual_files'):
            ctx['files']=ctx['manual_files']
            transition(job,'uploading' if job['policy']['mode']=='upload_then_delete' else 'verifying',60,ctx)
            return
        if identity['media_type']=='tv' and not identity.get('episode') and len(ctx['expected'])>1 and not ctx.get('selected_candidate') and not job['policy'].get('collection_only'):
            for number in ctx['expected'][:2000]:
                season=int(identity.get('season') or number//100000);episode=number if identity.get('season') else number%100000
                child_identity={k:v for k,v in identity.items() if k not in ('episode_start','episode_end')}
                child=create_job(job['title'],child_identity|{'season':season,'episode':episode},job['policy'])
            ctx['range_children']=len(ctx['expected'])
            transition(job,'searching',min(75,10+len(chosen if existing else [])*60//max(1,len(ctx['expected']))),ctx,300)
            return
        titles=[job['title'],meta.get('original_title',''),meta.get('original_name',''),meta.get('_title',''),*meta.get('_aliases',[])]
        if ctx.get('dian_feed_id'):
            with db.tx() as c:
                failed=c.execute("SELECT error FROM feed_entries WHERE feed_id=%s AND state='review' LIMIT 1",(uuid.UUID(ctx['dian_feed_id']),)).fetchone()
                missing=c.execute("SELECT 1 FROM feeds f WHERE f.id=%s AND f.config->>'intake_scan_complete'='true' AND NOT EXISTS(SELECT 1 FROM feed_entries e WHERE e.feed_id=f.id) LIMIT 1",(uuid.UUID(ctx['dian_feed_id']),)).fetchone()
            if failed:raise UpstreamError('癫影分享转存需要处理，请到网盘分享记录查看错误；未重复解锁',permanent=True)
            if missing:
                # A fully read collection can truthfully lack this episode.
                # Exclude only this candidate for this job and try other already
                # authorized sources. Do not retry an uncertain transfer here.
                ctx.setdefault('rejected_candidates',[]).append(__import__('orchestrator.sources',fromlist=['fingerprint']).fingerprint(ctx['candidate']))
                ctx['rejected_candidates']=ctx['rejected_candidates'][-100:]
                ctx['source_retry_at']=int(time.time())+21600
                with db.tx() as c:c.execute("UPDATE feeds SET enabled=false,manual_requested=false,config=config||'{\"intake_superseded\":true}'::jsonb WHERE id=%s",(uuid.UUID(ctx['dian_feed_id']),))
                ctx.pop('dian_feed_id');ctx.pop('candidate',None)
                transition(job,'searching',0,ctx,1);return
            transition(job,'searching',10,ctx,30);return
        from . import sources
        if ctx.get('source_retry_at') and time.time()>=ctx['source_retry_at']:
            ctx.pop('rejected_candidates',None);ctx.pop('source_retry_at',None)
        candidates=sources.collect(identity,job['title'],titles,job['policy'],ctx.get('selected_candidate'),ctx.get('rejected_candidates',[]))
        if not candidates:
            if job['policy'].get('_subscription_id'):
                ctx['_waiting_sources']=True
                transition(job,'searching',0,ctx,min(21600,int(job['policy'].get('rss_interval_seconds',900))))
                return
            raise UpstreamError('当前下载来源策略下暂无身份、季集、画质和容量均合规的资源；请在下载源调度 / 任务处理检查暂停、分享率或指定来源',retry_after=600 if ctx.get('rejected_candidates') else 21600)
        ctx.pop('_waiting_sources',None)
        desired=job['policy'].get('quality','2160p')
        if job['policy'].get('upgrade') and job['policy'].get('upgrade_quality'):
            candidates=[x for x in candidates if media.resolution_rank(media.quality(x['title'])['resolution'])>=media.resolution_rank(desired)]
            if not candidates:raise Deferred('尚未检索到目标高清版本，保留现有资源并等待下一轮',retry_after=21600)
        ctx['candidate']=dict(candidates[0])
        if ctx['candidate'].get('url'):
            ctx['candidate']['url_secret']=seal({'url':ctx['candidate'].pop('url')})
        if job['policy'].get('execution_mode')=='manual' and not ctx.get('execution_confirmed'):
            ctx.update(dispatch_hold=True,_resume_state='searching',candidate_confirmation=True,selected_candidate=dict(ctx['candidate']))
            transition(job,'blocked',0,ctx)
            with db.tx() as c:emit(c,job,'searching',0,'已匹配资源，等待管理员确认执行；尚未下载或转存')
            return
        if ctx['candidate'].get('kind')=='cloud_share':
            from . import share_intake
            site=next((r for r in db.connectors('dianying') if str(r['id'])==ctx['candidate']['source']),None)
            if not site:raise UpstreamError('癫影网页来源已停用',permanent=True)
            choices=share_intake.account_options();target=job['policy'].get('primary_account') or next(iter(job['policy'].get('account_ids') or []),None) or site['config'].get('target_account')
            choice=next((a for a in choices if a['id']==target and a['native_share']),None)
            if not choice:raise UpstreamError('请为癫影任务指定已授权的115主盘，未消耗解锁额度',permanent=True)
            url=adapter(site).acquire(ctx['candidate'],identity)
            bound=dict(identity)
            if identity.get('episode'):bound.update(episode_start=identity['episode'],episode_end=identity['episode'])
            result=share_intake.submit(share_intake.Intake(url=url,account_id=uuid.UUID(target),title_hint=job['title'],identity=bound))
            feed_id=result.get('id') or result.get('feed_id')
            if not feed_id:raise UpstreamError('分享队列没有返回任务凭证；未重复解锁',permanent=True)
            with db.tx() as c:
                options={k:v for k,v in job['policy'].items() if k in ('primary_account','secondary_accounts','quality','max_size_gb')}
                options['automatic_intake']=not bool(ctx.get('manual_run'))
                options['intake_job_id']=str(job['id'])
                c.execute('UPDATE feeds SET manual_requested=%s,config=config||%s WHERE id=%s',(bool(ctx.get('manual_run')),Jsonb(options),uuid.UUID(feed_id)))
            ctx['dian_feed_id']=str(feed_id);transition(job,'searching',10,ctx,30);return
        if job['policy']['mode']=='cloud_direct':
            raise UpstreamError('直存网盘需驱动提供官方转存/离线下载能力；当前候选为种子，未降级到本地下载',permanent=True)
        transition(job,'downloading',10,ctx)
    elif job['state']=='downloading':
        qb_rows=db.connectors('qbittorrent')
        if not qb_rows:
            raise UpstreamError('尚未配置下载器',permanent=True)
        qb=adapter(qb_rows[0])
        tag='jw-'+str(job['id'])
        torrents=qb.find(tag)
        if not torrents:
            with db.tx() as admission:
                admission.execute('SELECT pg_advisory_xact_lock(67922154)')
                from .automation import settings as automation_settings
                all_active=qb.api('GET','torrents/info',params={'filter':'downloading'}).json()
                active=[x for x in all_active if x.get('state') not in ('pausedDL','stoppedDL','queuedDL','error','missingFiles')]
                if len(active)>=int(automation_settings()['max_downloads']):
                    raise Deferred('下载并发达到预算，等待空闲槽位',retry_after=60)
                free=shutil.disk_usage(config.ROOT).free
                needed=job['context']['candidate']['size']
                if free-needed<float(job['policy']['min_free_gb'])*1024**3:
                    raise Deferred('磁盘低水位，下载调度已背压',retry_after=600)
                from . import sources
                rows=sources.catalog();row=rows.get(ctx['candidate']['source'])
                if not sources.eligible(row,job['policy'],rows):
                    ctx.pop('candidate',None)
                    if ctx.get('selected_candidate'):raise Deferred('手选来源暂不可下载，请更换候选或解除站点暂停',retry_after=600)
                    transition(job,'searching',5,ctx,1);return
                try:torrent=adapter(row).torrent(ctx['candidate'])
                except UpstreamError as e:
                    # Never switch sources after qBittorrent accepted a torrent;
                    # preserve its files and tracker obligations for manual handling.
                    if ctx.get('selected_candidate'):raise
                    ctx.setdefault('rejected_candidates',[]).append(sources.fingerprint(ctx['candidate']))
                    ctx['rejected_candidates']=ctx['rejected_candidates'][-100:]
                    ctx['source_retry_at']=int(time.time())+600
                    ctx['source_failover_note']=redacted_error(e);ctx.pop('candidate',None)
                    db.audit('source_failover','取种未下单，改用其他合规候选；下载器已有任务不会自动换源',job['id'])
                    transition(job,'searching',5,ctx,3);return
                from .adapters import torrent_payload_size
                actual_size=torrent_payload_size(torrent)
                from .capacity import admit
                admit(job,actual_size)
                if actual_size>float(job['policy']['max_size_gb'])*1024**3:
                    raise UpstreamError('实际种子文件总容量超过任务预算，未下单',permanent=True)
                if free-actual_size<float(job['policy']['min_free_gb'])*1024**3:
                    raise Deferred('实际种子容量触发磁盘低水位，未下单',retry_after=600)
                directory=config.ROOT/'downloads'/str(job['id'])
                from . import pt_accounting
                ctx['accounting']=pt_accounting.admit(job,row,ctx['candidate'],actual_size)
                directory.mkdir(parents=True,exist_ok=True)
                qb.add(torrent,tag,str(directory),int(job['policy'].get('download_limit_kib',4096)))
                transition(job,'downloading',10,ctx,30)
                return
        tor=torrents[0]
        if float(tor.get('progress',0))<1 and ctx.get('candidate',{}).get('discount_until'):
            from . import pt_accounting,sources
            billing_rows=sources.catalog()
            billed=pt_accounting.billing_source(billing_rows.get(ctx['candidate']['source']),billing_rows) if ctx['candidate']['source'] in billing_rows else None
            if billed and billed['config'].get('download_cost_mode')=='free_only' and pt_accounting.estimate(billed,ctx['candidate'])['factor']:
                qb.stop(tor['hash'])
                raise Deferred('免费优惠即将结束或失效，已暂停未完成下载；源文件和保种数据保留，请调整预算后手动继续',retry_after=3600)
        from .seed_sources import effective
        if float(tor.get('progress',0))>=1 and not effective(job)['seed_enabled'] and tor.get('state') not in ('stoppedUP','pausedUP'):
            qb.stop(tor['hash'])
        if tor.get('state') in ('error','missingFiles'):
            raise UpstreamError('下载器报告文件丢失或磁盘错误')
        if float(tor.get('progress',0))<1:
            transition(job,'downloading',min(55,10+int(float(tor.get('progress',0))*45)),ctx,60)
            return
        files=[]
        for f in qb.files(tor['hash']):
            if Path(f['name']).suffix.lower() not in media.VIDEO or float(f.get('progress',0))<1:
                continue
            p=local_path(str(config.ROOT/'downloads'/str(job['id'])/f['name']),[config.ROOT/'downloads'/str(job['id'])])
            if p.stat().st_size!=int(f['size']) or time.time()-p.stat().st_mtime<30:
                raise Deferred('文件尚未稳定落盘',retry_after=60)
            from . import naming
            parsed=naming.parse(f['name'])
            name=p.name
            if not parsed.get('manual_reason') and parsed.get('season') and parsed.get('episode'):
                name=naming.standard_name({'_title':job['title']},identity|{'season':parsed['season'],'episode':parsed['episode']},p.name)
            files.append({'path':str(p),'name':name,'size':p.stat().st_size,'seeding':True})
        files=select_files(files,identity,ctx['expected'],job['policy'].get('quality','1080p'))
        if not coverage(files,identity,ctx['expected']):
            # Partial season packs remain usable: import every requested episode
            # through a deduplicated child workflow, keep the parent pending.
            if files and not identity.get('episode') and not job['policy'].get('collection_only'):
                for entry in files:
                    season,episode=media.episode_number(entry['name'])
                    child_identity={k:v for k,v in identity.items() if k not in ('episode_start','episode_end')}
                    child=create_job(job['title'],child_identity|{'season':season,'episode':episode},job['policy'])
                    if child['state']=='searching':
                        with db.tx() as c:c.execute("UPDATE jobs SET context=context||%s,next_run=now() WHERE id=%s",(Jsonb({'manual_files':[entry],'manual_run':True}),child['id']))
                ctx.pop('candidate',None);ctx.pop('selected_candidate',None)
                ctx['partial_imports']=len(files)
                transition(job,'searching',60,ctx,21600)
                return
            raise UpstreamError('种子文件未覆盖指定季集；可在任务处理页核对文件并调整范围',permanent=True)
        ctx['files']=files
        ctx['seeding']=True
        transition(job,'uploading' if job['policy']['mode']=='upload_then_delete' else 'verifying',60,ctx)
    elif job['state']=='uploading':
        accounts=[x for x in db.connectors('openlist') if str(x['id']) in job['policy'].get('account_ids',[]) and not x['config'].get('read_only') and not x['config'].get('provider_capabilities',{}).get('no_upload')]
        if not accounts:
            raise UpstreamError('存储策略未选择可写网盘账号',permanent=True)
        uploaded=ctx.setdefault('uploaded',[])
        for f in ctx['files']:
            if any(x.get('source')==f['path'] for x in uploaded):
                continue
            row=next((a for a in accounts if str(a['id'])==job['policy'].get('primary_account')),accounts[0])
            cloud=OpenList(row)
            p=local_path(f['path'],[config.ROOT/'downloads',config.ROOT/'staging'])
            staging=stage_upload(job,p,int(f['size']))
            remote=row['config'].get('root','/').rstrip('/')+'/'+safe_name(job['title'])+'/'+safe_name(p.name)
            try:
                info=cloud.stat(remote)
            except UpstreamError as e:
                if e.permanent:
                    raise
                info={}
            if not info:
                cloud.upload(staging,remote,int(job['policy'].get('upload_limit_kib',job['policy'].get('download_limit_kib',4096))))
                raise Deferred('上传请求已提交，等待远端完成后再校验',retry_after=60)
            if int(info.get('size',-1))!=p.stat().st_size:
                raise UpstreamError('远端同名文件大小不同，禁止覆盖或删本地',permanent=True)
            rid=save_resource(job,row['id'],remote,p.stat().st_size)
            uploaded.append({'id':str(rid),'connector_id':str(row['id']),'path':remote,'size':p.stat().st_size,
                             'name':p.name,'source':f['path'],'staging':str(staging)})
            transition(job,'uploading',65,ctx,10)
            return
        ctx['files']=uploaded
        transition(job,'verifying',75,ctx)
    elif job['state']=='verifying':
        refresh_file_references(job)
        if 'expected' not in ctx:ctx['expected']=sorted(media.expected_episodes(media.metadata(identity,job['title']),identity))
        for f in ctx['files']:
            if f.get('connector_id'):
                row=next(x for x in db.connectors('openlist') if str(x['id'])==f['connector_id'])
                info=OpenList(row).stat(f['path'])
                if int(info.get('size',-1))!=f['size']:
                    raise UpstreamError('网盘校验失败，保留本地文件')
            else:
                p=local_path(f['path'],[config.ROOT/'downloads',config.ROOT/'library',config.ROOT/'staging'])
                if p.stat().st_size!=f['size'] or time.time()-p.stat().st_mtime<30:
                    raise Deferred('文件未稳定落盘',retry_after=60)
            f['id']=str(save_resource(job,f.get('connector_id'),f['path'],f['size']))
        if not coverage(ctx['files'],identity,ctx['expected']):
            raise UpstreamError('资源覆盖不完整，未标记完成',permanent=True)
        transition(job,'importing',80,ctx)
    elif job['state']=='importing':
        refresh_file_references(job)
        from . import library_routes
        identity.update(library_routes.apply_job(job))
        meta=media.metadata(identity,job['title'])
        from . import libraries
        libraries.refresh_for_import(emby)
        libraries.binding(identity,meta)
        from . import duplicates
        if duplicates.before_import(job):
            cleanup_uploaded(job)
            from . import replicas
            replicas.plan_job(job)
            transition(job,'completed',100,ctx);return
        if not ctx.get('organized'):
            if job['policy'].get('organize_cloud'):
                from . import libraries
                for entry in ctx['files']:libraries.place_resource(job,entry,meta)
            ctx['organized']=media.organize(job,ctx['files'],meta)
            emby.changed([x.replace(str(config.ROOT/'library'),'/media/jianwei') for x in ctx['organized']])
            transition(job,'importing',90,ctx,30)
            return
        found=emby.find(identity)
        if not found:
            raise Deferred('等待 Emby 增量识别',retry_after=60)
        parent=found[0]
        if identity['media_type']=='tv':
            if identity.get('episode'):
                mapped=found
                # 回调核实资料源时使用父剧 ID；子集映射保留原生单集 ID。
                series=emby.find(identity | {'episode':None})
                parent=series[0] if series else parent
            else:
                params={'Fields':'Path,ProviderIds,MediaSources,MediaStreams','Limit':1000}
                if identity.get('season'):params['Season']=int(identity['season'])
                episodes=emby.api('GET','/Shows/'+str(parent['Id'])+'/Episodes',params=params).json().get('Items',[])
                present={int(x.get('IndexNumber',0)) if identity.get('season') else int(x.get('ParentIndexNumber',0))*100000+int(x.get('IndexNumber',0)) for x in episodes}
                if not set(ctx['expected']).issubset(present):
                    raise Deferred('Emby 尚未识别全部目标集数',retry_after=120)
                mapped=episodes
        else:
            mapped=found
        with db.tx() as c:
            for index,f in enumerate(ctx['files']):
                organized=ctx.get('organized') or []
                stem=Path(organized[index]).stem if index<len(organized) else Path(f['name']).stem
                match=next((x for x in mapped if Path(x.get('Path','')).stem==stem),None)
                if not match:raise Deferred('等待 Emby 识别已整理文件的准确季集与路径',retry_after=60)
                if match:
                    if identity['media_type']=='movie' and index==0:parent=match
                    sources=match.get('MediaSources') or []
                    source=next((s for s in sources if f['id'] in s.get('Path','')),sources[0] if len(sources)==1 else {})
                    probe=match|{'MediaSources':[source],'MediaStreams':source.get('MediaStreams',[])} if source else match
                    labels=media.native_labels(media.quality(f['name']),probe)|{'primary_source':bool(source and sources and source.get('Id')==sources[0].get('Id'))}
                    c.execute("UPDATE resources SET emby_item_id=%s,emby_source_id=%s,labels=(labels-'library_detached')||%s,mapping_version=mapping_version+1 WHERE id=%s",(str(match['Id']),str(source.get('Id') or ''),Jsonb(labels),f['id']))
        ctx['emby_id']=str(parent['Id'])
        if identity['media_type']=='tv' and not ctx.get('season_covers_synced'):
            media.sync_season_covers(emby,parent['Id'],identity)
            ctx['season_covers_synced']=True
        if not ctx.get('mapping_refreshed'):
            # STRM probing can precede its Emby ID mapping. Refresh only mapped
            # items once after committing the mapping, then await recognition.
            for item in mapped[:100]:
                emby.api('POST','/Items/'+str(item['Id'])+'/Refresh',params={'Recursive':'false','MetadataRefreshMode':'FullRefresh','ImageRefreshMode':'Default','ReplaceAllMetadata':'false','ReplaceAllImages':'false'})
            ctx['mapping_refreshed']=True
            transition(job,'importing',95,ctx,30)
            return
        if not ctx.get('artwork_synced'):
            from . import artwork
            artwork.sync(emby,parent['Id'],identity,ctx['files'],meta)
            ctx['artwork_synced']=True
            transition(job,'importing',96,ctx,5)
            return
        for f in ctx['files']:
            if f['id'] in ctx.get('native_probed',[]):continue
            with db.tx() as c:resource=c.execute('SELECT emby_item_id,emby_source_id,labels FROM resources WHERE id=%s',(f['id'],)).fetchone()
            if not resource or not resource['emby_item_id']:raise Deferred('等待文件映射提交后再探测媒体',retry_after=60)
            info=emby.probe(resource['emby_item_id'],resource['emby_source_id'])
            source=next((s for s in info['MediaSources'] if s.get('Id')==resource['emby_source_id'] and s.get('MediaStreams')),None)
            if not source:
                # Emby can replace provisional STRM source IDs after probe.
                # Rebind only a unique exact owned path and verified size.
                exact=[s for s in info['MediaSources'] if f['id'] in s.get('Path','') and s.get('MediaStreams') and int(s.get('Size') or 0)==int(f['size'])]
                if len(exact)==1:source=exact[0]
            if not source or not source.get('MediaStreams'):raise Deferred('原生媒体版本仍在更新，等待重新探测',retry_after=60)
            labels=media.native_labels(resource['labels'],{'MediaSources':[source]})
            new_source=str(source.get('Id') or resource['emby_source_id'])
            with db.tx() as c:
                c.execute('UPDATE resources SET labels=labels||%s,emby_source_id=%s WHERE id=%s',(Jsonb(labels),new_source,f['id']))
                if new_source!=resource['emby_source_id']:
                    c.execute("UPDATE resources SET emby_source_id=%s,mapping_version=mapping_version+1 WHERE labels->>'replica_of'=%s AND emby_item_id=%s AND emby_source_id=%s",(new_source,f['id'],resource['emby_item_id'],resource['emby_source_id']))
                    c.execute('DELETE FROM link_cache')
            ctx.setdefault('native_probed',[]).append(f['id'])
            transition(job,'importing',97,ctx,5)
            return
        cleanup_uploaded(job)
        from . import replicas
        replicas.plan_job(job)
        transition(job,'completed',100,ctx)

def cleanup_uploaded(job):
    ctx=job['context']
    if job['policy'].get('delete_after_upload') and job['policy']['mode']=='upload_then_delete':
        for f in ctx['files']:
            if f.get('staging') and Path(f['staging']).exists():
                row=next(x for x in db.connectors('openlist') if str(x['id'])==f['connector_id'])
                f['cleanup_result']=media.cleanup(job,f['staging'],f['path'],f['id'],OpenList(row))
            from .download_cleanup import one_file
            f['source_cleanup_result']=one_file(job,f)

def select_files(files,identity,expected,quality):
    ordered=sorted(files,key=lambda f:(media.quality(f['name'])['resolution']==quality,media.resolution_rank(media.quality(f['name'])['resolution']),f['size']),reverse=True)
    if identity['media_type']=='music':return [f for f in ordered if Path(f['name']).suffix.lower() in media.AUDIO]
    if identity['media_type'] in ('movie','music'):
        return ordered[:1]
    picked={}
    for f in ordered:
        ep=media.episode_number(f['name'])
        if ep and (not identity.get('season') or ep[0]==identity['season']) and (ep[1] if identity.get('season') else ep[0]*100000+ep[1]) in expected:
            picked.setdefault(ep,f)
    return list(picked.values())

def stop_seeding_if_disabled():
    from .seed_sources import effective,job_for
    for row in db.connectors('qbittorrent'):
        qb=adapter(row)
        for item in qb.api('GET','torrents/info',params={'filter':'completed'}).json():
            if item.get('state') in ('stoppedUP','pausedUP'):continue
            if not any(t.strip().startswith('jw-') for t in str(item.get('tags','')).split(',')):continue
            try:job=job_for(item)
            except Exception:job=None
            if effective(job)['seed_enabled'] if job else (config.DEFAULT_POLICY|db.setting('policy',{}))['seed_enabled']:continue
            qb.stop(item['hash'])
            db.audit('seeding','已按全局及单种子策略停止保种，是否清理由独立保留源策略决定',row['id'])


def stop_owned_download(job):
    if not job['context'].get('candidate'):return
    rows=db.connectors('qbittorrent')
    if not rows:raise UpstreamError('请恢复下载器连接以暂停本任务下载；已有文件保留',retry_after=600)
    qb=adapter(rows[0])
    for torrent in qb.find('jw-'+str(job['id'])):
        qb.stop(torrent['hash'])

def stage_upload(job,source,expected):
    """Copy atomically; a crashed previous copy must never become an upload source."""
    import os
    info=source.stat()
    if info.st_size!=expected or time.time()-info.st_mtime<30:raise Deferred('下载源尚未稳定或大小变化，未执行上传',retry_after=60)
    directory=config.ROOT/'staging'/str(job['id'])
    directory.mkdir(parents=True,exist_ok=True)
    staging=directory/source.name
    if staging.exists():
        local_path(staging,[config.ROOT/'staging'])
        if staging.stat().st_nlink!=1:raise UpstreamError('上传暂存与其他文件存在硬链接，停止覆盖',permanent=True)
        if staging.stat().st_size==expected:return staging
    if shutil.disk_usage(config.ROOT).free-expected<float(job['policy']['min_free_gb'])*1024**3:raise Deferred('暂存空间不足，保留下载源',retry_after=600)
    temporary=directory/(source.name+'.copying')
    if temporary.exists():
        local_path(temporary,[config.ROOT/'staging'])
        if temporary.stat().st_nlink!=1:raise UpstreamError('暂存复制路径异常',permanent=True)
    with source.open('rb') as original,temporary.open('wb') as copied:
        while chunk:=original.read(1024*1024):copied.write(chunk)
        copied.flush();os.fsync(copied.fileno())
    after=source.stat()
    if (info.st_ino,info.st_size,info.st_mtime_ns)!=(after.st_ino,after.st_size,after.st_mtime_ns) or temporary.stat().st_size!=expected:raise Deferred('暂存复制期间源文件改变，保留源文件并重试',retry_after=60)
    with temporary.open('rb') as copied:os.fsync(copied.fileno())
    temporary.replace(staging)
    return staging

def coverage(files, identity, expected):
    if identity['media_type'] in ('movie','music'):
        return bool(files)
    return bool(expected) and set(expected).issubset({ep[1] if identity.get('season') else ep[0]*100000+ep[1] for f in files if (ep:=media.episode_number(f['name'])) and (not identity.get('season') or ep[0]==int(identity['season']))})

def resource_entry(r):
    return {'id':str(r['id']),'connector_id':str(r['connector_id']) if r['connector_id'] else None,'path':r['path'],'size':r['size'],'name':Path(r['path']).name,'provider_hash':r.get('provider_hash','')}

def refresh_file_references(job):
    """Follow a verified relocation by resource UUID, never by guessed filename.

    Independent import/reconciliation can organize Inbox while an older job is
    waiting. Keep cleanup's local source/staging receipts, but use the current
    same-account, same-identity, same-size resource for subsequent cloud checks.
    """
    for entry in job['context'].get('files',[]):
        if not entry.get('id') or not entry.get('connector_id'):continue
        with db.tx() as c:r=c.execute('SELECT * FROM resources WHERE id=%s',(entry['id'],)).fetchone()
        if not r or not r['available'] or r['retired_at']:continue
        if str(r['connector_id'])!=str(entry['connector_id']) or r['size']!=entry['size'] or r['labels'].get('content_changed'):
            raise Deferred('资源内容或账号已变化，保留原任务待核对；不沿用旧路径',retry_after=300)
        identity=job['identity']
        if any(str(identity.get(k,''))!=str(r['identity'].get(k,'')) for k in ('source','media_id','media_type')):
            raise Deferred('资源资料身份已变更，请核对原任务；未覆盖新资料',retry_after=300)
        if any(identity.get(k) and identity[k]!=r['identity'].get(k) for k in ('season','episode')):
            raise Deferred('资源季集已变更，请核对任务范围；未使用其他剧集',retry_after=300)
        if entry.get('provider_hash') and entry['provider_hash']!=r['provider_hash']:
            raise Deferred('资源强散列已变更，未沿用旧校验凭证',retry_after=300)
        if entry['path']!=r['path']:
            entry['path']=r['path'];entry['name']=Path(r['path']).name
        if r['provider_hash']:entry['provider_hash']=r['provider_hash']

def save_resource(job, connector_id, path, size):
    identity=dict(job['identity'])
    if identity.get('media_type')=='tv' and (ep:=media.episode_number(Path(path).name)):
        identity={k:v for k,v in identity.items() if k not in ('episode_start','episode_end')}
        identity.update(season=ep[0],episode=ep[1])
    key=media.asset_key(identity)
    with db.tx() as c:
        old=c.execute('SELECT id FROM resources WHERE connector_id IS NOT DISTINCT FROM %s::uuid AND path=%s',(connector_id,path)).fetchone()
        if old:
            c.execute('UPDATE resources SET asset_key=%s,identity=%s,labels=labels||%s,size=%s,available=true,missing_since=NULL,verified_at=now(),mapping_version=mapping_version+1,updated_at=now() WHERE id=%s',
                      (key,Jsonb(identity),Jsonb(media.quality(path)),size,old['id']))
            return old['id']
        rid=uuid.uuid4()
        c.execute('INSERT INTO resources(id,asset_key,connector_id,path,size,identity,labels,verified_at) VALUES(%s,%s,%s,%s,%s,%s,%s,now())',
                  (rid,key,connector_id,path,size,Jsonb(identity),Jsonb(media.quality(path))))
        return rid

def work_once(owner,manual_only=False):
    job=claim(owner,manual_only)
    if not job:
        return False
    stop=threading.Event()
    thread=threading.Thread(target=heartbeat,args=(job,stop),daemon=True)
    thread.start()
    try:
        from .task_priority import operation
        with operation(job['context'].get('manual_run',False) or job['context'].get('share_origin',False)):
            step(job)
    except Exception as e:
        permanent=isinstance(e,UpstreamError) and e.permanent
        attempt=job['attempt']+(0 if isinstance(e,Deferred) else 1)
        failed=attempt>=job['max_attempts']
        state='failed' if failed else 'blocked' if permanent else job['state']
        job['context']['_resume_state']=job['state']
        delay=max(getattr(e,'retry_after',0),min(21600,30*2**min(attempt,9)))+random.randint(0,15)
        msg=redacted_error(e)
        with db.tx() as c:
            c.execute("UPDATE jobs SET state=%s,last_error=%s,attempt=%s,next_run=now()+%s*interval '1 second',context=%s,updated_at=now() WHERE id=%s AND lease_owner=%s",(state,msg,attempt,delay,Jsonb(job['context']),job['id'],owner))
            if failed:
                emit(c,job,'failed',job['progress'],msg)
            from .observability import error
            error('task',e,job['id'],conn=c)
    finally:
        stop.set()
        thread.join(timeout=1)
        with db.tx() as c:
            c.execute('UPDATE jobs SET lease_owner=NULL,lease_until=NULL WHERE id=%s AND lease_owner=%s',(job['id'],owner))
    return True
