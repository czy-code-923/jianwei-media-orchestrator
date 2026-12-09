import hashlib,json,importlib.util
from pathlib import Path
import pytest
spec=importlib.util.spec_from_file_location('storage_maintenance',Path(__file__).parents[1]/'scripts/storage_maintenance.py')
maintenance=importlib.util.module_from_spec(spec);spec.loader.exec_module(maintenance)

def test_backup_plan_keeps_two_latest_rollback_and_an_older_day():
    gib=1024**3
    values=[{'name':x+'.tar.age','size':5*gib} for x in ['20261207-030000','20261207-020000','20261207-010000','20261206-030000','20261205-030000']]
    removed=maintenance.plan(values,maintenance.DEFAULT,['20261207-020000.tar.age'])
    assert {x['name'] for x in removed}=={'20261207-010000.tar.age','20261205-030000.tar.age'}

def test_retention_does_not_delete_without_proven_recovery_or_when_corrupt(tmp_path):
    folder=tmp_path/'backups';folder.mkdir();(tmp_path/'runtime/host').mkdir(parents=True)
    for name in ['20261207-030000','20261207-020000','20261207-010000']:(folder/(name+'.tar.age')).write_bytes(b'fixture')
    cfg=maintenance.DEFAULT|{'backup_count':2}
    with pytest.raises(ValueError,match='恢复点'):maintenance.prune(tmp_path,cfg)
    newest=folder/'20261207-030000.tar.age';newest.with_name(newest.name+'.sha256').write_text('a'*64)
    with pytest.raises(ValueError,match='完整性'):maintenance.prune(tmp_path,cfg)
    assert len(list(folder.glob('*.tar.age')))==3

def test_retention_preserves_unknown_files_and_symlinks(tmp_path):
    folder=tmp_path/'backups';folder.mkdir();(tmp_path/'runtime/host').mkdir(parents=True)
    for n in range(1,5):
        p=folder/('20261207-0'+str(n)+'0000.tar.age');p.write_bytes(b'fixture');p.with_name(p.name+'.sha256').write_text(hashlib.sha256(b'fixture').hexdigest())
    (folder/'important.txt').write_text('preserve');outside=tmp_path/'outside';outside.write_bytes(b'preserve')
    (folder/'20261101-010000.tar.age').symlink_to(outside)
    result=maintenance.prune(tmp_path,maintenance.DEFAULT)
    assert result['removed']==1 and outside.read_bytes()==b'preserve' and (folder/'important.txt').exists()

def test_backup_count_and_capacity_boundaries():
    for value in [{'backup_count':0},{'backup_budget_gb':1},{'enabled':'true'}]:
        with pytest.raises(ValueError):maintenance.options(value)


def test_single_snapshot_validates_latest_and_preserves_old_if_corrupt(tmp_path):
    folder=tmp_path/'backups';folder.mkdir();(tmp_path/'runtime/host').mkdir(parents=True)
    for i in range(1,4):
        p=folder/f'20261209-0{i}0000.tar.age';p.write_bytes(b'valid')
        p.with_name(p.name+'.sha256').write_text(hashlib.sha256(b'valid').hexdigest())
    newest=folder/'20261209-030000.tar.age';newest.write_bytes(b'corrupt')
    cfg=maintenance.options({'backup_count':1})
    with pytest.raises(ValueError):maintenance.prune(tmp_path,cfg,{'file':'20261209-010000.tar.age'})
    assert len(list(folder.glob('*.tar.age')))==3
    newest.write_bytes(b'valid')
    assert maintenance.prune(tmp_path,cfg,{'file':'20261209-010000.tar.age'})['retained']==1
    assert newest.exists()

def test_all_recovery_points_protected_does_not_rehash_without_deletion(tmp_path,monkeypatch):
    folder=tmp_path/'backups';folder.mkdir();(tmp_path/'runtime/host').mkdir(parents=True)
    for n in range(1,4):(folder/f'20261207-0{n}0000.tar.age').write_bytes(b'fixture')
    monkeypatch.setattr(maintenance.hashlib,'file_digest',lambda *a:pytest.fail('No deletion planned; no repeated scan of large protected backups'))
    result=maintenance.prune(tmp_path,maintenance.DEFAULT,{'file':'20261207-010000.tar.age'})
    assert result=={'removed':0,'bytes':0,'retained':3}
