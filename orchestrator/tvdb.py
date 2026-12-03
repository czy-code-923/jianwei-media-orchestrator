"""Bounded TheTVDB v4 search and default-order episode metadata."""
import json
from . import db
from .adapters import Adapter,UpstreamError
from .security import seal,unseal,digest

class TVDB(Adapter):
    def token(self):
        key=digest('tvdb-auth:'+str(self.row['id'])+':'+digest(json.dumps(self.secret,sort_keys=True)))
        with db.tx() as c:cached=c.execute('SELECT value FROM source_search_cache WHERE key=%s AND expires_at>now()',(key,)).fetchone()
        if cached:return unseal(cached['value'])['token']
        body={'apikey':self.secret.get('token','')}
        if self.secret.get('pin'):body['pin']=self.secret['pin']
        token=(self.json('POST','/v4/login',json=body).get('data') or {}).get('token')
        if not token:raise UpstreamError('TVDB 未返回有效授权，请检查项目密钥与 PIN',permanent=True)
        with db.tx() as c:c.execute("INSERT INTO source_search_cache(key,value,expires_at) VALUES(%s,%s,now()+interval '1 day') ON CONFLICT(key) DO UPDATE SET value=excluded.value,expires_at=excluded.expires_at",(key,seal({'token':token})))
        return token
    def get(self,path,**params):
        key=digest('tvdb-data:'+str(self.row['id'])+':'+path+':'+json.dumps(params,sort_keys=True))
        with db.tx() as c:cached=c.execute('SELECT value FROM source_search_cache WHERE key=%s AND expires_at>now()',(key,)).fetchone()
        if cached and not getattr(self,'refresh',False):return unseal(cached['value'])
        result=self.json('GET','/v4/'+path,headers={'Authorization':'Bearer '+self.token()},params=params)
        with db.tx() as c:c.execute("INSERT INTO source_search_cache(key,value,expires_at) VALUES(%s,%s,now()+interval '15 minutes') ON CONFLICT(key) DO UPDATE SET value=excluded.value,expires_at=excluded.expires_at",(key,seal(result)))
        return result
    def test(self):self.token();return {'ok':True,'language':'zho','episode_order':'default'}
    def search(self,q,kind='tv'):
        data=self.get('search',query=q,type='movie' if kind=='movie' else 'series',limit=20).get('data',[])
        return [{'id':int(x['tvdb_id']),'name':(x.get('translations') or {}).get('zho') or x['name'],'overview':(x.get('overviews') or {}).get('zho') or x.get('overview',''),'source':'tvdb','canonical':True,'first_air_date':x.get('first_air_time') or x.get('year',''),'poster_url':x.get('image_url','')} for x in data if str(x.get('tvdb_id','')).isdigit()]
    def metadata(self,identity):
        movie=identity['media_type']=='movie';kind='movies' if movie else 'series';mid=str(int(identity['media_id']))
        data=self.get(kind+'/'+mid+'/extended').get('data') or {}
        if str(data.get('id',''))!=mid:raise UpstreamError('TVDB 未核实该影片或剧集编号',permanent=True)
        translated={}
        try:translated=self.get(kind+'/'+mid+'/translations/zho').get('data') or {}
        except UpstreamError as error:
            if error.status!=404:raise
        genre_map={'animation':16,'documentary':99,'reality':10764,'talk show':10767}
        country={'chn':'CN','china':'CN','jpn':'JP','japan':'JP','kor':'KR','usa':'US','gbr':'GB'}.get(str(data.get('country','')).lower(),str(data.get('country','')).upper())
        result={'id':int(mid),'title':translated.get('name') or data.get('name'),'overview':translated.get('overview') or data.get('overview',''),'_provider':'tvdb','_poster_url':data.get('image',''),
                'first_air_date':data.get('firstAired') or data.get('year',''),'release_date':data.get('first_release',{}).get('date','') if isinstance(data.get('first_release'),dict) else '',
                'origin_country':[country] if country else [],'genres':[{'id':genre_map.get(str(x.get('name','')).lower(),0),'name':x.get('name','')} for x in data.get('genres',[])],
                'status':'Returning Series' if (data.get('status') or {}).get('name') in ('Continuing','Upcoming') else 'Ended','_aliases':[x.get('name','') if isinstance(x,dict) else x for x in data.get('aliases',[])]}
        if movie:return result
        seasons={};query={'season':int(identity['season'])} if identity.get('season') else {}
        for page in range(20):
            response=self.get('series/'+mid+'/episodes/default/zho',page=page,**query)
            for ep in (response.get('data') or {}).get('episodes',[]):
                s=int(ep.get('seasonNumber') or 0);number=int(ep.get('number') or 0)
                if number<=0 or identity.get('season') and s!=int(identity['season']):continue
                group=seasons.setdefault(s,{'season_number':s,'episodes':[]})
                group['episodes'].append({'id':ep['id'],'episode_number':number,'name':ep.get('name',''),'overview':ep.get('overview',''),'air_date':ep.get('aired',''),'_still_url':ep.get('image','')})
            if not (response.get('links') or {}).get('next'):break
        else:raise UpstreamError('TVDB 季集超过本次分页预算，请指定季数后重试',permanent=True)
        for season in data.get('seasons',[]):
            group=seasons.get(int(season.get('number') or 0))
            if group and season.get('image'):group['_poster_url']=season['image']
        if identity.get('season'):result['_season']=seasons.get(int(identity['season']),{'season_number':int(identity['season']),'episodes':[]})
        else:result['_seasons']=[seasons[k] for k in sorted(seasons) if k>0]
        return result
