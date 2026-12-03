"""One metadata search catalog for search, subscriptions and safe recognition."""
import json
from fastapi import HTTPException
from . import db,media,providers
from .security import seal,unseal,digest

def normalized(value):
    import re,unicodedata
    return re.sub(r'[^\w]','',unicodedata.normalize('NFKC',str(value))).casefold()

def available():
    rows=db.connectors(enabled=False)
    return [{'id':kind,'name':data['name'],'types':data['types'],'canonical':kind in ('tmdb','tvdb','musicbrainz'),
             'configured':any(x['kind']==kind and x['enabled'] for x in rows) or kind=='musicbrainz',
             'hint':'可直接入库与追新' if kind in ('tmdb','tvdb') else '音乐专辑资料' if kind=='musicbrainz' else '辅助资料：选择后匹配影视身份，不能拿辅助编号冒充TMDB/TVDB'} for kind,data in providers.CATALOG.items()]

def search(q,kind='tv',source='tmdb'):
    if not 2<=len(q)<=100 or kind not in ('tv','movie','animation','anime','documentary','variety','music','book','novel'):raise HTTPException(400,'请输入片名并选择类型')
    if kind in ('book','novel') and source=='tmdb':source='openlibrary'
    if kind=='music' and source=='tmdb':source='musicbrainz'
    if source not in providers.CATALOG:raise HTTPException(400,'资料源不在当前目录中')
    key=digest('metadata-search:'+source+':'+kind+':'+normalized(q))
    with db.tx() as c:cached=c.execute('SELECT value FROM source_search_cache WHERE key=%s AND expires_at>now()',(key,)).fetchone()
    if cached:return unseal(cached['value'])
    rows=db.connectors(source)
    if source!='musicbrainz' and not rows:raise HTTPException(409,'请先在刮削资料源配置并启用 '+providers.CATALOG[source]['name'])
    if source in providers.REGISTRY:
        items=providers.REGISTRY[source](rows[0]).search(q,kind)
    elif source=='musicbrainz':
        from . import music
        items=music.search(q)
    elif source=='tvdb':items=media.TVDB(rows[0]).search(q,kind)
    else:
        search_kind='movie' if kind=='movie' else 'tv'
        data=media.TMDB(rows[0]).get('search/'+search_kind,query=q,include_adult='false')
        items=[{k:x.get(k) for k in ('id','name','title','original_name','original_title','overview','poster_path','first_air_date','release_date')}|{'source':'tmdb','canonical':True} for x in data.get('results',[])[:20]]
    result={'items':items,'source':source}
    with db.tx() as c:c.execute("INSERT INTO source_search_cache(key,value,expires_at) VALUES(%s,%s,now()+interval '6 hours') ON CONFLICT(key) DO UPDATE SET value=excluded.value,expires_at=excluded.expires_at",(key,seal(result)))
    return result

def resolve_aux(source,mid,kind='tv'):
    if source not in providers.REGISTRY:raise HTTPException(400,'请先选择辅助资料条目')
    rows=db.connectors(source)
    if not rows:raise HTTPException(409,'辅助资料源尚未启用')
    data=providers.REGISTRY[source](rows[0]).metadata({'media_id':mid})
    result=search(data.get('title',''),kind,'tmdb')
    return {'items':[x|{'metadata_links':{source:str(mid)}} for x in result['items']],
            'message':'请选择对应影视身份；辅助资料编号仅用于补充海报和简介'}
