"""Bounded backup retention. Never prune media, volumes, keys or live images."""
import hashlib,json,pathlib,re,time

DEFAULT={'enabled':True,'backup_count':3,'backup_budget_gb':16}

def options(value=None):
    value=DEFAULT|(value or {})
    if type(value['enabled']) is not bool or type(value['backup_count']) is not int or not 1<=value['backup_count']<=30 or type(value['backup_budget_gb']) is not int or not 10<=value['backup_budget_gb']<=500:raise ValueError('备份保留份数1–30、容量10–500GiB')
    return value

def plan(files,cfg,protected=()):
    ordered=sorted(files,key=lambda x:x['name'],reverse=True)
    if cfg['backup_count']==1:return ordered[1:]
    keep={f['name'] for f in ordered[:2]}|set(protected)
    used=sum(f['size'] for f in ordered if f['name'] in keep);days={n[:8] for n in keep}
    # Keep an older daily snapshot before redundant same-day upgrade backups.
    for f in sorted(ordered,key=lambda x:(x['name'][:8] in days,-int(x['name'][:8]),x['name']),reverse=False):
        if f['name'] in keep:continue
        if len(keep)>=cfg['backup_count']:break
        if used+f['size']>cfg['backup_budget_gb']*1024**3:continue
        keep.add(f['name']);days.add(f['name'][:8]);used+=f['size']
    return [f for f in ordered if f['name'] not in keep]

def prune(root,cfg,previous=None):
    root=pathlib.Path(root);folder=root/'backups';cfg=options(cfg)
    if not cfg['enabled'] or not folder.exists():return {'removed':0,'bytes':0}
    if folder.is_symlink() or folder.resolve()!=root.resolve()/'backups':raise ValueError('备份清理路径不安全')
    files=[]
    for p in folder.iterdir():
        if re.fullmatch(r'\d{8}-\d{6}\.tar\.age',p.name) and p.is_file() and not p.is_symlink():files.append({'name':p.name,'size':p.stat().st_size})
    ordered=sorted(files,key=lambda x:x['name'],reverse=True)
    if len(ordered)<2:return {'removed':0,'bytes':0}
    protected=[previous['file']] if previous and previous.get('file') else []
    removed=plan(files,cfg,protected)
    if not removed:return {'removed':0,'bytes':0,'retained':len(files)}
    # New backups have independent checksums. On legacy installations one
    # verified rollback receipt is required before deleting older snapshots.
    proven=0
    for f in ordered[:1 if cfg['backup_count']==1 else 2]:
        p=folder/f['name'];side=p.with_name(p.name+'.sha256')
        expected=side.read_text().strip().split()[0] if side.is_file() and not side.is_symlink() else (previous or {}).get('sha256') if f['name']==(previous or {}).get('file') else ''
        if expected:
            if not re.fullmatch(r'[a-f0-9]{64}',expected) or hashlib.file_digest(p.open('rb'),'sha256').hexdigest()!=expected:raise ValueError('保留备份完整性校验失败，未清理')
            proven+=1
    if not proven:raise ValueError('缺少可核验的恢复点，未删除旧备份')
    journal={'at':int(time.time()),'removed':removed,'kept':[f for f in ordered if f not in removed]}
    receipt=root/'runtime/host/backup-retention.json';receipt.write_text(json.dumps(journal));receipt.chmod(0o600)
    for f in removed:
        p=folder/f['name']
        if p.is_symlink() or p.parent.resolve()!=folder.resolve() or not p.is_file() or p.stat().st_size!=f['size']:raise ValueError('备份在清理前变化，已停止')
        p.unlink();side=p.with_name(p.name+'.sha256')
        if side.is_file() and not side.is_symlink():side.unlink()
    return {'removed':len(removed),'bytes':sum(f['size'] for f in removed),'retained':len(files)-len(removed)}
