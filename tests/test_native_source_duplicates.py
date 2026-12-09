import pytest
from orchestrator import cloud_mirrors
from orchestrator.adapters import UpstreamError
from test_workflow import isolated


def source():
    return {'path':'/drive/Library/episode.mkv','size':123,'provider_file_id':'','provider_hash':'a'*40}


def candidate(fid, cid='10', **kw):
    return {'fid':fid,'cid':cid,'n':'episode.mkv','s':123,'sha':'a'*40,**kw}


def adapter(monkeypatch, values, folders=None):
    calls=[]
    class API:
        addition={}
        def __init__(self, account):pass
        def request(self, method, path, params):
            calls.append((path,params))
            if path=='/files/search':return {'data':values}
            assert path=='/files'
            return {'path':[{'cid':'0','name':''},{'cid':params['cid'],'name':folders[params['cid']]}]}
    monkeypatch.setattr(cloud_mirrors,'Share115',API)
    return calls


def test_repeated_search_rows_are_one_native_identity(monkeypatch):
    calls=adapter(monkeypatch,[candidate('1'),candidate('1')])
    assert cloud_mirrors.file_info(source(),{'config':{'root':'/drive'}})[1]=='1'
    assert len(calls)==1


def test_stored_pickcode_disambiguates_identical_copies(monkeypatch):
    calls=adapter(monkeypatch,[candidate('1',pc='other'),candidate('2',pc='exact')])
    assert cloud_mirrors.file_info(source()|{'provider_file_id':'exact'},{'config':{'root':'/drive'}})[1]=='2'
    assert len(calls)==1


def test_identical_files_require_exact_source_folder(monkeypatch):
    calls=adapter(monkeypatch,[candidate('1'),candidate('2','20')],{'10':'Other','20':'Library'})
    assert cloud_mirrors.file_info(source(),{'config':{'root':'/drive'}})[1]=='2'
    assert len(calls)==3


def test_duplicate_lookup_is_bounded_and_does_not_guess(monkeypatch):
    calls=adapter(monkeypatch,[candidate(str(i),str(i)) for i in range(5)])
    with pytest.raises(UpstreamError,match='唯一强散列'):cloud_mirrors.file_info(source(),{'config':{'root':'/drive'}})
    assert len(calls)==1


def test_name_and_size_match_without_hash_are_never_accepted(monkeypatch):
    adapter(monkeypatch,[candidate('1',sha='b'*40)])
    with pytest.raises(UpstreamError,match='唯一强散列'):cloud_mirrors.file_info(source(),{'config':{'root':'/drive'}})
