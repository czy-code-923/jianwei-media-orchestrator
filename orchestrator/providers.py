"""Public metadata catalog. Supplemental IDs never replace canonical media IDs."""
import re,uuid
from . import db
from .adapters import Adapter,UpstreamError

CATALOG={
 'tmdb':{'name':'TMDB','url':'https://api.themoviedb.org','types':['movie','tv','animation'],'credentials':'项目 API Key / Read Token','license':'TMDB 使用条款与署名；商业用途需单独核实'},
 'tvdb':{'name':'TheTVDB','url':'https://api4.thetvdb.com','types':['movie','tv'],'credentials':'项目 API Key；订阅密钥还需 PIN','license':'并非普遍免费；使用自己的已授权项目密钥'},
 'bangumi':{'name':'Bangumi','url':'https://api.bgm.tv','types':['animation','book','music'],'credentials':'公开条目无需令牌；受限条目不自动访问','license':'保留 Bangumi 来源署名'},
 'tvmaze':{'name':'TVmaze','url':'https://api.tvmaze.com','types':['tv'],'credentials':'公开 API 无需密钥','license':'CC BY-SA；保留来源与许可'},
 'openlibrary':{'name':'Open Library','url':'https://openlibrary.org','types':['book','novel'],'credentials':'公开目录无需密钥','license':'目录与封面版权分别遵守来源要求；不下载书籍正文'},
 'musicbrainz':{'name':'MusicBrainz / Cover Art Archive','url':'https://musicbrainz.org','types':['music'],'credentials':'公开资料无需密钥','license':'元数据与唱片封面分别按来源许可使用'},
}
UA='JianweiMedia/0.6 (https://github.com/czy-code-923/jianwei-media-orchestrator)'

class Public(Adapter):
    def get(self,path,**params):return self.json('GET',path,params=params,headers={'User-Agent':UA})

class Bangumi(Public):
    def test(self):
        value=self.get('/v0/subjects/12')
        if value.get('id')!=12:raise UpstreamError('Bangumi 返回无效条目')
        return {'ok':True,'public_metadata':True,'source':'bangumi'}
    def search(self,q,kind='animation'):
        values=self.json('POST','/v0/search/subjects',json={'keyword':q,'filter':{'type':[1 if kind in ('book','novel') else 3 if kind=='music' else 2]}},params={'limit':20},headers={'User-Agent':UA}).get('data',[])
        return [{'id':x['id'],'name':x.get('name_cn') or x.get('name'),'overview':x.get('summary',''),'first_air_date':x.get('date',''),'source':'bangumi','poster_url':(x.get('images') or {}).get('large',''),'canonical':False} for x in values]
    def metadata(self,identity):
        x=self.get('/v0/subjects/'+str(int(identity['media_id'])))
        return {'id':x['id'],'title':x.get('name_cn') or x.get('name'),'overview':x.get('summary',''),'_poster_url':(x.get('images') or {}).get('large',''),'_provider':'bangumi','_aliases':[x.get('name','')],'first_air_date':x.get('date','')}

class TVMaze(Public):
    def test(self):
        value=self.get('/shows/1')
        if value.get('id')!=1:raise UpstreamError('TVmaze 返回无效条目')
        return {'ok':True,'public_metadata':True,'license':'CC BY-SA'}
    def search(self,q,kind='tv'):
        return [{'id':x['show']['id'],'name':x['show']['name'],'overview':re.sub('<[^>]*>','',x['show'].get('summary') or ''),'source':'tvmaze','first_air_date':x['show'].get('premiered',''),'canonical':False} for x in self.get('/search/shows',q=q)[:20]]
    def metadata(self,identity):
        mid=str(int(identity['media_id']));x=self.get('/shows/'+mid)
        images=self.get('/shows/'+mid+'/images');background=next((i['resolutions']['original']['url'] for i in images if i.get('type')=='background'),'')
        return {'id':x['id'],'title':x['name'],'overview':re.sub('<[^>]*>','',x.get('summary') or ''),'_poster_url':(x.get('image') or {}).get('original',''),'_backdrop_url':background,'_provider':'tvmaze','first_air_date':x.get('premiered','')}

class OpenLibrary(Public):
    def test(self):
        if 'docs' not in self.get('/search.json',q='Dune',limit=1,fields='key,title'):raise UpstreamError('Open Library 返回无效目录')
        return {'ok':True,'catalog_only':True}
    def search(self,q,kind='book'):
        values=self.get('/search.json',q=q,limit=20,lang='zh',fields='key,title,author_name,first_publish_year,cover_i').get('docs',[])
        return [{'id':x['key'].split('/')[-1],'name':x['title'],'overview':' / '.join(x.get('author_name',[])),'first_air_date':str(x.get('first_publish_year','')),'source':'openlibrary','poster_url':'https://covers.openlibrary.org/b/id/'+str(x['cover_i'])+'-L.jpg' if x.get('cover_i') else '','canonical':False,'catalog_only':True} for x in values]
    def metadata(self,identity):
        mid=str(identity['media_id'])
        if not re.fullmatch(r'OL\d+W',mid):raise UpstreamError('Open Library 需要作品编号 OL…W',permanent=True)
        x=self.get('/works/'+mid+'.json');desc=x.get('description','');cover=next(iter(x.get('covers',[])),0)
        return {'id':mid,'title':x['title'],'overview':desc.get('value','') if isinstance(desc,dict) else desc,'_provider':'openlibrary','_poster_url':'https://covers.openlibrary.org/b/id/'+str(cover)+'-L.jpg' if cover>0 else ''}

REGISTRY={'bangumi':Bangumi,'tvmaze':TVMaze,'openlibrary':OpenLibrary}

def public_defaults():
    from psycopg.types.json import Jsonb
    for kind in REGISTRY:
        with db.tx() as c:
            if not c.execute('SELECT 1 FROM connectors WHERE kind=%s',(kind,)).fetchone():
                c.execute('INSERT INTO connectors(id,kind,name,enabled,config) VALUES(%s,%s,%s,true,%s)',(uuid.uuid5(uuid.NAMESPACE_URL,'jianwei-public:'+kind),kind,CATALOG[kind]['name'],Jsonb({'url':CATALOG[kind]['url'],'concurrency':1,'interval_seconds':5})))

def supplement(meta,identity):
    """Only explicit source IDs or verified external-ID lookup; never fuzzy auto bind."""
    result=dict(meta);links=identity.get('metadata_links',{});notes=[]
    from .metadata_policy import order
    priority=order()
    for source,mid in sorted(links.items(),key=lambda x:priority.index(x[0]) if x[0] in priority else 999):
        if source not in REGISTRY:continue
        rows=db.connectors(source)
        if not rows:continue
        try:
            data=REGISTRY[source](rows[0]).metadata({'media_id':mid})
            for key in ('_poster_url','_backdrop_url'):
                if data.get(key):result.setdefault(key,data[key])
            if not result.get('overview'):result['overview']=data.get('overview','')
            notes.append({'source':source,'id':str(mid),'license':CATALOG[source]['license']})
        except Exception as error:notes.append({'source':source,'error':type(error).__name__})
    if notes:result['_supplemental_sources']=notes
    return result
