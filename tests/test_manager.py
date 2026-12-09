import hashlib
import importlib.util
import io
import json
import tarfile
from pathlib import Path
import pytest

def test_backup_covers_shared_strm_tree_but_rejects_unrelated_and_symlink_paths(tmp_path,monkeypatch):
    pytest.importorskip('fcntl')
    spec=importlib.util.spec_from_file_location('manager_backup_test',Path(__file__).parents[1]/'scripts/manager.py')
    manager=importlib.util.module_from_spec(spec);spec.loader.exec_module(manager)
    root=tmp_path/'manager';legacy=tmp_path/'legacy';state=root/'runtime/host'
    state.mkdir(parents=True)
    monkeypatch.setattr(manager,'ROOT',root);monkeypatch.setattr(manager,'LEGACY',legacy);monkeypatch.setattr(manager,'STATE',state)
    library=legacy/'runtime/media/jianwei';library.mkdir(parents=True)
    for name in ['episode.strm','episode.nfo','episode.chi.ass','poster.jpg','source.mkv']:(library/name).write_text('fixture')
    quarantined=root/'runtime/data/quarantine/mappings/resource';quarantined.mkdir(parents=True)
    (quarantined/'missing.strm').write_text('recoverable mapping')
    (quarantined/'must-not-backup.mkv').write_text('video')
    (root/'VERSION').write_text('test');(state/'backup.agekey').write_text('test identity')
    (root/'.env').write_text('JW_LIBRARY='+str(library)+'\n')
    monkeypatch.setattr(manager,'dc',lambda *args:b'-- disposable SQL')
    archives=[]
    import itertools
    stamps=iter(range(100000,100020));monkeypatch.setattr(manager.time,'strftime',lambda *args:'20261207-'+str(next(stamps)))
    def run(args,**kwargs):
        if args[0]=='age-keygen':return b'age1fixture'
        raise AssertionError(args)
    class Sink(io.BytesIO):
        def close(self):
            with tarfile.open(fileobj=io.BytesIO(self.getvalue())) as a:archives.append(a.getnames())
            Path(self.out).write_bytes(b'encrypted fixture');super().close()
    class Encrypt:
        def __init__(self,args,**kwargs):self.stdin=Sink();self.stdin.out=args[args.index('-o')+1]
        def wait(self,**kwargs):return 0
        def kill(self):pass
    monkeypatch.syspath_prepend(str(Path(__file__).parents[1]/'scripts'))
    monkeypatch.setattr(manager,'run',run)
    monkeypatch.setattr(manager.subprocess,'Popen',Encrypt);monkeypatch.setattr(manager,'prune_images',lambda:[])
    result=manager.backup()
    assert (root/'backups'/result['file']).exists()
    assert {'database.sql','library/episode.strm','library/episode.nfo','library/poster.jpg','backup-manifest.json'}<=set(archives[0])
    assert 'library/source.mkv' not in archives[0]
    assert 'library/episode.chi.ass' in archives[0]
    assert 'data/quarantine/mappings/resource/missing.strm' in archives[0]
    assert 'data/quarantine/mappings/resource/must-not-backup.mkv' not in archives[0]
    for invalid in [legacy/'runtime/media',tmp_path/'unrelated']:
        (root/'.env').write_text('JW_LIBRARY='+str(invalid)+'\n')
        with pytest.raises(ValueError):manager.backup()
    alias=root/'alias';alias.symlink_to(library,target_is_directory=True)
    (root/'.env').write_text('JW_LIBRARY='+str(alias)+'\n')
    with pytest.raises(ValueError):manager.backup()
    (root/'.env').write_text('JW_LIBRARY='+str(library)+'\n')
    (quarantined/'unsafe.strm').symlink_to(library/'episode.strm')
    with pytest.raises(ValueError):manager.backup()

def test_certificate_renew_keeps_private_entrance_closed_and_delete_requires_domain(tmp_path,monkeypatch):
    pytest.importorskip('fcntl')
    spec=importlib.util.spec_from_file_location('manager_cert_under_test',Path(__file__).parents[1]/'scripts/manager.py')
    manager=importlib.util.module_from_spec(spec);spec.loader.exec_module(manager)
    monkeypatch.setattr(manager,'LEGACY',tmp_path/'legacy');monkeypatch.setattr(manager,'STATE',tmp_path/'host')
    manager.STATE.mkdir();(manager.STATE/'cloudflare.ini').write_text('protected-test-placeholder')
    network=manager.LEGACY/'runtime/network';network.mkdir(parents=True);(network/'Caddyfile').write_text('existing-playback-config\n')
    (network/'letsencrypt').mkdir()
    manager.write('domain.json',{'domain':'manager.example.com','status':'disabled','email':'admin@example.com','accept_terms':True})
    calls=[];monkeypatch.setattr(manager,'run',lambda args,**kwargs:calls.append(args) or b'')
    manager.certificate({},renew=True)
    assert manager.read('domain.json')['status']=='disabled'
    assert not (network/'letsencrypt/companions/jianwei-media.caddy').exists()
    assert (network/'letsencrypt/companions/jianwei-media.disabled').exists()
    with pytest.raises(ValueError):manager.execute('certificate_delete',{'confirm_domain':'playback.example.com'})
    manager.execute('certificate_delete',{'confirm_domain':'manager.example.com'})
    assert manager.read('domain.json')['certificate_deleted']
    assert calls[-1][:3]==['certbot','delete','--non-interactive'] and 'jw-manager.example.com' in calls[-1]
    assert 'existing-playback-config' in (network/'Caddyfile').read_text()

def test_verified_upgrade_loads_image_and_rolls_back_source(tmp_path,monkeypatch):
    pytest.importorskip('fcntl')
    path=Path(__file__).parents[1]/'scripts'/'manager.py'
    spec=importlib.util.spec_from_file_location('manager_under_test',path)
    manager=importlib.util.module_from_spec(spec);spec.loader.exec_module(manager)
    monkeypatch.setattr(manager,'ROOT',tmp_path)
    state=tmp_path/'runtime'/'host';state.mkdir(parents=True)
    monkeypatch.setattr(manager,'STATE',state)
    (tmp_path/'scripts').mkdir()
    for name,content in [('compose.yaml','old compose'),('VERSION','0.2.0'),('scripts/manager.py','old manager'),('.env','JW_IMAGE=sha256:old\n')]:
        (tmp_path/name).write_text(content)
    version='0.2.3'
    image=f'jianwei-media-{version}-image.tar.gz'
    source=f'jianwei-media-{version}-source.tar.gz'
    archive=io.BytesIO()
    with tarfile.open(fileobj=archive,mode='w:gz') as tar:
        for name,content in [('VERSION',version),('compose.yaml','new compose'),('scripts/manager.py','new manager')]:
            raw=content.encode();info=tarfile.TarInfo('source/'+name);info.size=len(raw);tar.addfile(info,io.BytesIO(raw))
    blobs={image:b'fake-image',source:archive.getvalue(),'release.json':json.dumps({'version':version,'schema':1}).encode()}
    blobs['SHA256SUMS']='\n'.join(hashlib.sha256(raw).hexdigest()+'  '+name for name,raw in blobs.items()).encode()
    release={'draft':False,'assets':[{'name':name,'browser_download_url':'https://assets.example/'+name} for name in blobs]}
    def fetch(url,asset=False):
        return io.BytesIO(blobs[url.rsplit('/',1)[1]] if asset else json.dumps(release).encode())
    monkeypatch.setattr(manager,'fetch',fetch)
    loaded=[]
    def run(args,**kwargs):
        if args[:2]==['docker','load']:
            target=Path(args[-1]);assert target.is_file() and target.name==image
            loaded.append(target.name);return b'loaded'
        if args[:3]==['docker','image','inspect']:return b'sha256:new\n'
        raise AssertionError(args)
    monkeypatch.setattr(manager,'run',run)
    monkeypatch.setattr(manager,'backup',lambda:{'file':'verified.age'})
    monkeypatch.setattr(manager,'prune_images',lambda:[])
    monkeypatch.setattr(manager,'dc',lambda *args:b'')
    monkeypatch.setattr(manager,'health',lambda:None)
    ownership=[]
    monkeypatch.setattr(manager.os,'chown',lambda path,uid,gid:ownership.append((path,uid,gid)))
    monkeypatch.syspath_prepend(str(Path(__file__).parents[1]/'scripts'))
    import lease_recovery
    drained=[]
    monkeypatch.setattr(lease_recovery,'recover',lambda run,dc,drained=False:drained and {'recovered':0})
    manager.upgrade({'tag':'v'+version})
    # tarfile may also request chown(-1,-1) when tests run as root.
    assert [entry for entry in ownership if entry[1:]!=( -1,-1)]==[(tmp_path/'runtime/openlist-transfer',10004,10004)]
    assert (tmp_path/'runtime/openlist-transfer').stat().st_mode & 0o777==0o700
    assert loaded==[image]
    assert manager.environ()['JW_IMAGE']=='sha256:new'
    assert (tmp_path/'compose.yaml').read_text()=='new compose'
    manager.rollback()
    assert manager.environ()['JW_IMAGE']=='sha256:old'
    assert (tmp_path/'scripts/manager.py').read_text()=='old manager'
    assert (tmp_path/'VERSION').read_text()=='0.2.0'
