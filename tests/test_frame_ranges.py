import httpx,pytest
from orchestrator import artwork

@pytest.mark.parametrize('status,content_range,payload,valid',[
    (206,'bytes 4-9/10',b'123456',True),
    (200,'',b'123456',False),
    (206,'bytes 0-5/10',b'123456',False),
    (206,'bytes 4-9/11',b'123456',False),
    (206,'bytes 4-9/10',b'12345',False),
    (206,'bytes 4-9/10',b'1234567',False),
])
def test_mp4_index_recovery_requires_exact_bounded_range(tmp_path,status,content_range,payload,valid):
    source=tmp_path/'source.part';source.write_bytes(b'HEAD')
    def upstream(request):
        assert request.headers['range']=='bytes=4-9'
        return httpx.Response(status,headers={'Content-Range':content_range},content=payload)
    with httpx.Client(transport=httpx.MockTransport(upstream)) as client:
        assert artwork._mp4_tail(client,'https://image.tmdb.org/controlled-fixture',source,10)==valid
    assert source.read_bytes()==(b'HEAD123456' if valid else b'HEAD')

def test_mp4_tail_never_allocates_an_unbounded_or_incomplete_source(tmp_path):
    source=tmp_path/'source.part';source.write_bytes(b'HEAD')
    class NoNetwork:
        def stream(self,*args,**kwargs):raise AssertionError('invalid size must not contact upstream')
    for size in (0,4,1024**4+1):
        assert artwork._mp4_tail(NoNetwork(),'https://image.tmdb.org/fixture',source,size) is False
        assert source.read_bytes()==b'HEAD'
