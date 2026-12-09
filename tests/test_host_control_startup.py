import importlib.util,os,stat
from pathlib import Path
import pytest


def manager():
    spec=importlib.util.spec_from_file_location('host_control_fixture',Path(__file__).parents[1]/'scripts/manager.py')
    value=importlib.util.module_from_spec(spec);spec.loader.exec_module(value);return value


def test_control_key_is_recreated_after_volatile_directory_loss(tmp_path,monkeypatch):
    m=manager();monkeypatch.setattr(m,'SOCKET',tmp_path/'volatile'/'control.sock')
    changes=[];monkeypatch.setattr(m.os,'chown',lambda p,u,g:changes.append((str(p),u,g)))
    original=Path.stat
    def root_stat(self,*args,**kwargs):
        value=list(original(self,*args,**kwargs));value[4]=0;return os.stat_result(value)
    monkeypatch.setattr(Path,'stat',root_stat)
    m.prepare_control();key=m.SOCKET.parent/'control.key';first=key.read_text()
    assert len(first)==64 and stat.S_IMODE(key.stat().st_mode)==0o640 and all((u,g)==(0,10004) for _,u,g in changes)
    m.prepare_control();assert key.read_text()==first
    key.unlink();m.prepare_control();assert len(key.read_text())==64 and key.read_text()!=first


def test_control_channel_rejects_symlink_and_malformed_key(tmp_path,monkeypatch):
    m=manager();monkeypatch.setattr(m,'SOCKET',tmp_path/'volatile'/'control.sock')
    monkeypatch.setattr(m.os,'chown',lambda *args:None)
    m.SOCKET.parent.mkdir();outside=tmp_path/'outside';outside.write_text('secret')
    key=m.SOCKET.parent/'control.key';key.symlink_to(outside)
    with pytest.raises(ValueError,match='Unsafe'):m.prepare_control()
    assert outside.read_text()=='secret'
    key.unlink();key.write_text('broken')
    with pytest.raises(ValueError,match='Invalid'):m.prepare_control()
