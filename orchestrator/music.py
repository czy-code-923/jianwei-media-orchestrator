"""MusicBrainz 专辑资料；音乐不借用 TMDB 剧集身份。"""
import uuid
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
