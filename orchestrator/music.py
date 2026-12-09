"""MusicBrainz 专辑资料；音乐不借用 TMDB 剧集身份。"""
import uuid
import re
from pathlib import Path
from psycopg.types.json import Jsonb
from . import db
from .adapters import Adapter,CAPABILITIES

class MusicBrainz(Adapter):
    def test(self):
        self.json('GET','/ws/2/release-group',params={'fmt':'json','query':'releasegroup:Test','limit':1},headers={'User-Agent':'JianweiMedia/0.4 (https://github.com/czy-code-923/jianwei-media-orchestrator)'})
        return {'ok':True,'capabilities':CAPABILITIES['musicbrainz']}

def client():
    cid=uuid.uuid5(uuid.NAMESPACE_URL,'jianwei-musicbrainz')
    with db.tx() as c:
        c.execute("INSERT INTO connectors(id,kind,name,enabled,config) VALUES(%s,'musicbrainz','MusicBrainz 音乐资料',true,%s) ON CONFLICT DO NOTHING",(cid,Jsonb({'url':'https://musicbrainz.org','interval_seconds':2,'concurrency':1})))
        row=c.execute('SELECT * FROM connectors WHERE id=%s',(cid,)).fetchone()
    return MusicBrainz(row)

def get(path,**params):
    return client().json('GET','/ws/2/'+path,params={'fmt':'json',**params},headers={'User-Agent':'JianweiMedia/0.4 (https://github.com/czy-code-923/jianwei-media-orchestrator)'})

def search(title):
    data=get('release-group',query=title,limit=20)
    return [{'id':x['id'],'title':x['title'],'name':x['title'],'source':'musicbrainz','media_type':'music','release_date':x.get('first-release-date',''),
             'overview':' / '.join(a.get('name','') for a in x.get('artist-credit',[]) if isinstance(a,dict)),'poster_path':None} for x in data.get('release-groups',[])]

def metadata(identity):
    mid=str(uuid.UUID(str(identity['media_id'])));data=get('release-group/'+mid,inc='artists+genres')
    return {'id':mid,'title':data['title'],'overview':' / '.join(a.get('name','') for a in data.get('artist-credit',[]) if isinstance(a,dict)),
            'release_date':data.get('first-release-date',''),'genres':[{'name':x['name']} for x in data.get('genres',[])],
            '_aliases':[data['title']],'_provider':'musicbrainz'}


def identify_local(resource):
    """A recording absent from public catalogs gets an honest local identity.

    Do not invent a MusicBrainz release/artist for covers or practice tracks.
    File content, account and path bind the fallback and dedicated-library rule.
    """
    from . import media,library_routes
    from .security import seal
    stem=Path(resource['path']).stem
    title=re.sub(r'\s*\(\d+\)$','',re.sub(r'-\d{12,14}(?:\s*\(\d+\))?$','',stem))
    if '】' in title:title=title.rsplit('】',1)[-1]
    title=re.split(r'[_｜|]',title)[0].strip(' -') or stem
    mid=str(uuid.uuid5(uuid.NAMESPACE_URL,'jianwei-local-music:'+str(resource['connector_id'])+':'+resource.get('provider_hash','')+':'+str(resource['size'])+':'+title))
    identity=library_routes.identity(resource,{'source':'local_music','media_id':mid,'media_type':'music','category':'music'})
    db.save_setting('local-music:'+mid,seal({'id':mid,'title':title,'_title':title,'_provider':'local_music','overview':'本地文件资料；未冒充公开音乐资料库条目。原文件：'+Path(resource['path']).name}))
    return identity


def local_metadata(identity):
    from .security import unseal
    from .adapters import UpstreamError
    value=unseal(db.setting('local-music:'+str(uuid.UUID(identity['media_id'])),''))
    if not value:raise UpstreamError('本地音乐资料已移除，需重新识别原文件',permanent=True)
    return value
