"""可直达的任务处理、下载器管理和连接生命周期。"""
import json
import uuid
from pathlib import Path
from fastapi import Depends,HTTPException
from pydantic import BaseModel,Field
from psycopg.types.json import Jsonb
from . import db,config,media,workflow,cloud
from .adapters import adapter,OpenList
from .security import seal,unseal,cloud_path

def storage_policy(value):
    from .sources import normalize
    value=normalize(value)
    if value.get('execution_mode') not in (None,'auto','manual'):raise HTTPException(400,'执行方式必须是自动或人工确认')
    primary=value.get('primary_account') or next(iter(value.get('account_ids',[])),None)
    second=value.get('secondary_accounts',[])
    if second and not primary:
        defaults=db.setting('policy',{})
        primary=defaults.get('primary_account') or next(iter(defaults.get('account_ids',[])),None)
        if not primary:raise HTTPException(400,'设置副盘前请选择主盘')
    if len(second)>30:raise HTTPException(400,'最多配置 30 个副盘')
    seen={str(primary)}
    for row in second:
        key=str(uuid.UUID(row['account_id']))
        if key in seen or not 0<=int(row.get('retention_days',0))<=3650:raise HTTPException(400,'副盘不可重复，保存天数为 0–3650，0 表示永久')
        seen.add(key)
    if primary:
        valid={str(x['id']) for x in db.connectors('openlist',enabled=False) if not x['config'].get('deleting')}
        if not seen<=valid:raise HTTPException(400,'所选主盘或副盘不存在')
        value['primary_account']=str(uuid.UUID(primary));value['account_ids']=[str(primary)]
    return value


class Resolve(BaseModel):
    title:str=Field(default='',max_length=250)
    identity:dict
    policy:dict=Field(default_factory=dict)


class Confirm(BaseModel):confirm:bool=False

class TorrentAction(Confirm):
    confirm_name:str=Field(default='',max_length=500)
    seed_enabled:bool|None=None
    retain_source:bool|None=None

class Relocate(BaseModel):
    path:str=Field(min_length=1,max_length=2048)
    confirm_same_version:bool=False


def install(app,admin):
    @app.post('/api/resources/{rid}/relocate',dependencies=[Depends(admin)])
    def relocate(rid:uuid.UUID,body:Relocate):
        if not body.confirm_same_version:raise HTTPException(400,'请核对为同一媒体同一版本后确认')
        with db.tx() as c:resource=c.execute('SELECT * FROM resources WHERE id=%s',(rid,)).fetchone()
        if not resource or not resource['connector_id'] or resource['retired_at']:raise HTTPException(409,'仅支持当前有效网盘资源的路径修复')
        account=next(x for x in db.connectors('openlist') if x['id']==resource['connector_id'])
        path=cloud_path(body.path,account['config']['root']);info=OpenList(account).stat(path)
        if info.get('is_dir') or int(info.get('size',-1))!=resource['size']:raise HTTPException(409,'新文件大小不一致，不能沿用原版本映射')
        with db.tx() as c:
            duplicate=c.execute('SELECT * FROM resources WHERE connector_id=%s AND path=%s AND id<>%s FOR UPDATE',(account['id'],path,rid)).fetchone()
            if duplicate:
                if duplicate['emby_item_id'] or c.execute('SELECT 1 FROM replica_tasks WHERE source_id=%s',(duplicate['id'],)).fetchone():raise HTTPException(409,'该路径已关联其他媒体或副本任务，不能合并')
                c.execute('DELETE FROM resources WHERE id=%s',(duplicate['id'],))
            previous=(resource['labels'].get('previous_paths',[])+[resource['path']])[-20:]
            c.execute('UPDATE resources SET path=%s,available=true,missing_since=NULL,labels=labels||%s,mapping_version=mapping_version+1,verified_at=now() WHERE id=%s',(path,Jsonb({'previous_paths':previous}),rid))
            c.execute('DELETE FROM link_cache WHERE connector_id=%s',(account['id'],))
            db.audit('resource_relocate','管理员核对同媒体版本后修复网盘路径，原生媒体 ID 保持',rid,conn=c)
        return {'ok':True}
    class Bulk(BaseModel):
        ids:list[uuid.UUID]=Field(default_factory=list,max_length=500)
        all_confirmed:bool=False
        category:str=Field(default='',max_length=50)

    @app.post('/api/resources/scan',dependencies=[Depends(admin)])
    def scan():
        from .automation import settings
        if not settings()['scan_enabled'] or db.system()['paused']:raise HTTPException(409,'请先启用定时目录扫描并恢复系统调度')
        with db.tx() as c:
            c.execute("UPDATE index_cursors SET next_run=least(next_run,now()) WHERE failures=0 AND connector_id IN (SELECT id FROM connectors WHERE enabled AND kind='openlist')")
            db.audit('scan_requested','已预约增量目录扫描，继续遵守账号请求间隔、小时预算和失败退避',conn=c)
        return {'ok':True,'message':'已预约限速增量扫描；不会重置分页、风控退避或运行中的扫描'}

    @app.post('/api/resources/bulk-organize',dependencies=[Depends(admin)])
    def bulk(body:Bulk):
        from .recognition import submit,AutoOrganize
        with db.tx() as c:
            rows=c.execute("SELECT id FROM resources WHERE retired_at IS NULL AND available AND (%s OR id=ANY(%s)) AND (%s='' OR coalesce(identity->>'category',labels->>'category')=%s) AND identity ? 'media_id' AND emby_item_id='' ORDER BY updated_at LIMIT 1000",(body.all_confirmed,body.ids,body.category,body.category)).fetchall()
        if not rows:return {'ok':True,'submitted':0,'skipped':len(body.ids)}
        # Split into bounded durable batches; network requests never run in HTTP.
        batches=[]
        for offset in range(0,len(rows),100):batches.append(submit(AutoOrganize(ids=[r['id'] for r in rows[offset:offset+100]])))
        submitted=sum(r.get('count',0) for r in batches if not r.get('skipped'))
        return {'ok':True,'submitted':submitted,'skipped':len(rows)-submitted,'batches':[r.get('id') for r in batches]}

    @app.get('/api/downloads',dependencies=[Depends(admin)])
    def downloads():
        from . import seed_sources
        items=[];prefs=[]
        for row in db.connectors('qbittorrent'):
            qb=adapter(row)
            for torrent in qb.api('GET','torrents/info').json():
                owned=any(t.startswith('jw-') for t in str(torrent.get('tags','')).split(', '))
                try:job=seed_sources.job_for(torrent) if owned else None
                except HTTPException:job=None
                items.append({k:torrent.get(k) for k in ['hash','name','state','size','progress','ratio','seeding_time','dlspeed','upspeed','save_path','tags']}|{'connector_id':str(row['id']),'owned':owned,'job_id':str(job['id']) if job else None,'job_state':job['state'] if job else None,'source_policy':seed_sources.effective(job) if job else None,'seed_override':job['policy'].get('seed_override') if job else None,'retain_override':job['policy'].get('retain_source_override') if job else None})
            p=qb.api('GET','app/preferences').json();prefs.append({'id':str(row['id']),'dht':p.get('dht'),'pex':p.get('pex'),'lsd':p.get('lsd'),'max_ratio':p.get('max_ratio'),'max_seeding_time':p.get('max_seeding_time')})
        with db.tx() as c:cleanups=c.execute('SELECT id,name,mode,state,error,updated_at FROM download_deletions ORDER BY updated_at DESC LIMIT 20').fetchall()
        return {'items':items,'preferences':prefs,'seed_enabled':db.setting('policy',{}).get('seed_enabled',True),'retain_source':db.setting('policy',{}).get('retain_seeding',True),'cleanups':cleanups}

    @app.post('/api/downloads/{cid}/{torrent_hash}/{action}',dependencies=[Depends(admin)])
    def torrent_action(cid:uuid.UUID,torrent_hash:str,action:str,body:TorrentAction):
        from . import seed_sources
        import re
        if not re.fullmatch(r'[a-fA-F0-9]{40,64}',torrent_hash):raise HTTPException(400,'无效种子编号')
        row=next((r for r in db.connectors('qbittorrent') if r['id']==cid),None)
        if not row:raise HTTPException(404,'下载器不存在')
        qb=adapter(row);items=qb.api('GET','torrents/info',params={'hashes':torrent_hash}).json()
        if not items or not any(t.startswith('jw-') for t in str(items[0].get('tags','')).split(', ')):raise HTTPException(403,'只管理媒体管家创建的任务')
        if action in ('start','stop','policy'):
            jid=seed_sources.identity(items[0])
            with db.tx() as c:
                c.execute('SELECT id FROM jobs WHERE id=%s FOR UPDATE',(jid,))
                seed_sources.no_pending(c,jid)
        if action=='policy':
            seed_sources.set_policy(items[0],body.seed_enabled,body.retain_source)
            if body.seed_enabled is True and float(items[0].get('progress',0))>=1:qb.start(torrent_hash)
            elif body.seed_enabled is False:qb.stop(torrent_hash)
            return {'ok':True,'message':'单种子策略已保存，空值继承全局'}
        if action=='stop':
            qb.stop(torrent_hash)
            job=seed_sources.job_for(items[0])
            if job:seed_sources.set_policy(items[0],False,job['policy'].get('retain_source_override'))
        elif action=='start':
            tags=[t.strip() for t in items[0]['tags'].split(',')]
            with db.tx() as c:
                c.execute('SELECT id FROM jobs WHERE id=%s FOR UPDATE',(jid,))
                seed_sources.no_pending(c,jid)
                c.execute("UPDATE jobs SET policy=policy||'{\"manual_seed\":true,\"seed_override\":true}'::jsonb WHERE 'jw-'||id::text=ANY(%s)",(tags,))
            qb.start(torrent_hash)
        elif action in ('delete','delete-all','cleanup'):
            if not body.confirm:raise HTTPException(400,'请确认只删除种子任务，保留下载文件')
            if action=='delete-all' and body.confirm_name!=items[0]['name']:raise HTTPException(400,'请输入完整种子名称确认全删本地源')
            task=seed_sources.request(row,items[0],{'delete':'keep','delete-all':'all','cleanup':'auto'}[action],force=action=='cleanup')
            return {'ok':True,'id':task,'message':'已提交安全处理，可在下载器与保种的清理记录查看结果' if task else '当前保种、保留源或存储策略不允许自动清理'}
        else:raise HTTPException(400,'未知操作')
        db.audit('downloader','下载器操作：'+action+'；未删除媒体文件',torrent_hash)
        return {'ok':True}

    @app.post('/api/downloads/pt-settings',dependencies=[Depends(admin)])
    def pt_settings():
        for row in db.connectors('qbittorrent'):
            adapter(row).api('POST','app/setPreferences',data={'json':json.dumps({'dht':False,'pex':False,'lsd':False,'max_ratio_enabled':False,'max_seeding_time_enabled':False})})
        db.audit('downloader','已关闭 DHT/PeX/LSD；不自动删种，不擅自宣称满足每个 PT 的保种要求')
        return {'ok':True}

    @app.post('/api/download-cleanup/{tid}/retry',dependencies=[Depends(admin)])
    def retry_source_cleanup(tid:uuid.UUID,body:Confirm):
        if not body.confirm:raise HTTPException(400,'请确认按原清理凭证重试；不扩大删除范围')
        with db.tx() as c:
            old=c.execute('SELECT * FROM download_deletions WHERE id=%s',(tid,)).fetchone()
            if not old:raise HTTPException(404,'处理记录不存在')
            job=c.execute('SELECT * FROM jobs WHERE id=%s FOR UPDATE',(old['job_id'],)).fetchone()
            if job and job['state'] not in seed_sources.TERMINAL:raise HTTPException(409,'任务仍在执行，保留下载源')
            if old['mode']=='auto' and (not job or any(seed_sources.effective(job).values())):raise HTTPException(409,'当前策略要求保种或保留源，不允许自动清理')
            if not c.execute("UPDATE download_deletions SET state='queued',error='',lease_until=NULL,updated_at=now() WHERE id=%s AND state='failed' RETURNING id",(tid,)).fetchone():raise HTTPException(409,'仅失败记录可重试，执行中请等待')
        return {'ok':True,'message':'已保留原文件凭证并预约重试'}

    @app.get('/api/jobs/{jid}/attention',dependencies=[Depends(admin)])
    def attention(jid:uuid.UUID):
        with db.tx() as c:job=c.execute('SELECT * FROM jobs WHERE id=%s',(jid,)).fetchone()
        if not job:raise HTTPException(404,'任务不存在')
        files=[]
        if job['context'].get('candidate'):
            for row in db.connectors('qbittorrent'):
                qb=adapter(row)
                for torrent in qb.find('jw-'+str(jid)):
                    files.extend([{k:f.get(k) for k in ['name','size','progress','index']} for f in qb.files(torrent['hash'])])
        return {'id':jid,'title':job['title'],'identity':job['identity'],'policy':job['policy'],'state':job['state'],'error':job['last_error'],
                'files':files,'expected':job['context'].get('expected',[]),'partial_imports':job['context'].get('partial_imports',0),
                'links':[{'label':'检查网盘账号','page':'drives'},{'label':'下载器与保种','page':'downloaders'},{'label':'重新检索版本','page':'search'},{'label':'后台连接','page':'integrations'}]}

    @app.post('/api/jobs/{jid}/resolve',dependencies=[Depends(admin)])
    def resolve(jid:uuid.UUID,body:Resolve):
        with db.tx() as c:old=c.execute('SELECT * FROM jobs WHERE id=%s FOR UPDATE',(jid,)).fetchone()
        if not old or old['state'] not in ('blocked','searching','downloading','failed'):raise HTTPException(409,'仅处理等待或失败任务，已完成及取消任务不重启')
        if old['lease_until'] and old['lease_until'].timestamp()>__import__('time').time():raise HTTPException(409,'执行器正在处理，请稍后再试')
        policy=storage_policy(old['policy']|body.policy)
        if old['state'] in ('downloading',) and old['context'].get('candidate') and policy.get('quality')!=old['policy'].get('quality'):
            raise HTTPException(409,'任务已开始下载；请取消后选新版本执行。修改追新订阅可控制后续新集清晰度')
        if media.asset_key(body.identity)!=old['asset_key']:
            with db.tx() as c:
                if c.execute('SELECT 1 FROM requests WHERE job_id=%s',(jid,)).fetchone():raise HTTPException(409,'关联用户求片的季集范围请在用户管理系统确认，不能静默缩小请求')
            child=workflow.create_job(body.title or old['title'],body.identity,policy)
            # Existing download files are reused only after explicit bound identity.
            directory=config.ROOT/'downloads'/str(jid)
            entries=[{'name':p.name,'path':str(p),'size':p.stat().st_size} for p in directory.rglob('*') if p.is_file() and not p.is_symlink() and p.suffix.lower() in media.VIDEO]
            chosen=workflow.select_files(entries,child['identity'],media.expected_episodes(media.metadata(child['identity'],child['title']),child['identity']),policy['quality'])
            with db.tx() as c:
                if chosen:c.execute('UPDATE jobs SET context=context||%s WHERE id=%s',(Jsonb({'manual_files':chosen,'manual_run':True}),child['id']))
                c.execute('UPDATE jobs SET cancel_requested=true,next_run=now() WHERE id=%s',(jid,))
            return {'ok':True,'id':str(child['id'])}
        with db.tx() as c:
            ctx=old['context']|{'manual_run':True};ctx.pop('selected_candidate',None)
            state='blocked' if ctx.get('dispatch_hold') else old['context'].get('_resume_state','searching')
            c.execute("UPDATE jobs SET title=%s,policy=%s,state=%s,last_error='',attempt=0,next_run=now(),context=%s WHERE id=%s",(body.title or old['title'],Jsonb(policy),state,Jsonb(ctx),jid))
        return {'ok':True,'id':str(jid)}

    @app.post('/api/connectors/{cid}/delete',dependencies=[Depends(admin)])
    def delete_connector(cid:uuid.UUID,body:Confirm):
        if not body.confirm:raise HTTPException(400,'请确认移除连接，保留远端所有文件')
        with db.tx() as c:
            if c.execute("SELECT 1 FROM connectors WHERE config->>'tv_playback_id'=%s AND config->>'deleted' IS DISTINCT FROM 'true'",(str(cid),)).fetchone():raise HTTPException(409,'此TV通道仍被Cookie账号用于播放，请先解除绑定再移除')
            if c.execute("SELECT 1 FROM connectors WHERE id=%s AND config ? 'tv_playback_id'",(cid,)).fetchone():raise HTTPException(409,'此账号已绑定TV读取通道，请先解除绑定再移除')
        def references(value):
            if isinstance(value,dict):return any(references(x) for x in value.values())
            if isinstance(value,list):return any(references(x) for x in value)
            return value==str(cid)
        with db.tx() as c:
            row=c.execute('SELECT * FROM connectors WHERE id=%s FOR UPDATE',(cid,)).fetchone()
            if not row:raise HTTPException(404,'连接不存在')
            if c.execute('SELECT 1 FROM playback_leases WHERE connector_id=%s AND expires_at>now() LIMIT 1',(cid,)).fetchone():raise HTTPException(409,'此账号仍有播放，请结束播放并等待租约释放后移除')
            if c.execute("SELECT 1 FROM replica_tasks WHERE target_id=%s AND state NOT IN ('completed','failed','expired') LIMIT 1",(cid,)).fetchone():raise HTTPException(409,'此账号仍有副本任务，请等待任务结束')
            if c.execute("SELECT 1 FROM jobs WHERE state NOT IN ('completed','failed','cancelled') AND (policy->'account_ids' @> %s OR context::text LIKE %s) LIMIT 1",(Jsonb([str(cid)]),'%'+str(cid)+'%')).fetchone():raise HTTPException(409,'仍有活动任务使用此连接，请先暂停、迁移或取消任务')
            for setting in c.execute("SELECT value FROM settings WHERE key IN ('policy','gateway_policy')").fetchall():
                if references(setting['value']):raise HTTPException(409,'默认存储或热门副本策略仍引用此账号，请先在存储策略 / 播放调度中更换目标')
            if any(references(x['policy']) for x in c.execute('SELECT policy FROM subscriptions WHERE enabled').fetchall()):raise HTTPException(409,'自动追新仍引用此账号，请先更换订阅的主盘或副盘')
            if any(references(x['config']) for x in c.execute('SELECT config FROM feeds WHERE enabled').fetchall()):raise HTTPException(409,'RSS 或网盘订阅仍引用此账号，请先编辑相应订阅')
            # Persist quarantine before any provider call. reserve() locks and
            # rechecks this same row, so stale candidates cannot add a lease.
            c.execute("UPDATE connectors SET enabled=false,config=config||'{\"deleting\":true}'::jsonb WHERE id=%s",(cid,))
        if row['kind']=='openlist' and row['config'].get('managed_cloud'):
            try:
                with db.tx() as c:
                    c.execute('SELECT pg_advisory_xact_lock(67922102)')
                    with cloud.Control() as ctl:
                        mounts=ctl.storages();mount=next((x for x in mounts if x['mount_path']==row['config']['root']),None)
                        if mount:ctl.call('POST','storage/delete',params={'id':mount['id']})
                        cloud.snapshot([x for x in mounts if not mount or x['id']!=mount['id']])
            except Exception:
                db.audit('connector_delete_interrupted','移除中断，已暂停新分配；保留凭据供重试，不删除远端文件',cid)
                raise HTTPException(503,'连接移除未完成，账号已暂停分配；请检查网盘连接后重试移除')
        with db.tx() as c:
            c.execute("UPDATE connectors SET enabled=false,secret='',config=(config-'deleting')||'{\"deleted\":true}'::jsonb WHERE id=%s",(cid,))
            c.execute('UPDATE resources SET available=false,mapping_version=mapping_version+1 WHERE connector_id=%s',(cid,))
            c.execute('DELETE FROM link_cache WHERE connector_id=%s',(cid,))
            db.audit('connector_delete','已移除连接及凭据，远端媒体文件保留',cid,conn=c)
        return {'ok':True}

    @app.post('/api/feeds/{fid}/delete',dependencies=[Depends(admin)])
    def delete_feed(fid:uuid.UUID,body:Confirm):
        if not body.confirm:raise HTTPException(400,'请确认停止并移除订阅')
        with db.tx() as c:
            c.execute("UPDATE feeds SET enabled=false,config=config||'{\"deleted\":true}'::jsonb,secret=%s WHERE id=%s",(seal({'url':''}),fid))
            c.execute("UPDATE feed_entries SET state='skipped',error='订阅已移除' WHERE feed_id=%s AND state IN ('pending','review')",(fid,))
            c.execute('UPDATE connectors SET enabled=false WHERE id=%s',(fid,))
        return {'ok':True}
