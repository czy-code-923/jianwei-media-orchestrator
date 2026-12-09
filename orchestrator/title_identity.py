"""Exact multilingual title aliases, not substring or fuzzy identity matching."""
import json,re,time,unicodedata
from functools import lru_cache
from opencc import OpenCC
from psycopg.types.json import Jsonb
from . import db,config,media
from .security import digest

CJK=r'\u3400-\u9fff\u3040-\u30ff\uac00-\ud7af'
CONFLICT='文件夹与文件名片名不一致，需人工选择，不自动格式化'


@lru_cache(maxsize=8192)
def key(value):
    value=unicodedata.normalize('NFKC',str(value)).casefold()
    if re.search(r'[\u3400-\u9fff]',value):value=_simplifier().convert(value)
    value=re.sub(r'(?<=\d)\s*[×✕]\s*(?=\d)','x',value)
    value=value.replace('&',' and ')
    return re.sub(r'[\W_]+','',value)


@lru_cache(maxsize=1)
def _simplifier():return OpenCC('t2s')


def parts(value,year=None):
    from .release_names import titles
    candidates=titles(value,strip_year=False) or [str(value)]
    result=[]
    for text in candidates:
        if year:text=re.sub(r'(?<!\w)'+re.escape(str(year))+r'(?!\w)','',text).strip(' ._-[]()')
        if year:text=re.sub(r'^'+re.escape(str(year))+r'[ ._-]+(?=\S.{1,})','',text)
        # Explicit release-language suffixes; do not remove an arbitrary word
        # such as "English" from the actual title Johnny English.
        text=re.sub(r'(?i)[ ._-]+(?:Hindi|Tamil|Telugu|Mandarin|Cantonese|Dual[ ._-]*Audio|Multi[ ._-]*Audio)$','',text)
        if re.search('['+CJK+']',text) and re.search('[A-Za-z]',text):
            split=re.sub(r'(['+CJK+r'][0-9]*)[ ._]*(?=[A-Za-z])',r'\1\0',text)
            split=re.sub(r'([A-Za-z][0-9]*)[ ._]*(?=['+CJK+'])',r'\1\0',split)
            chunks=split.split('\0')
        else:chunks=[text]
        result.extend(x.strip(' -()（）') for x in chunks if key(x))
    return list(dict.fromkeys(result))


def names(meta):
    return [x for x in [meta.get('_title'),meta.get('title'),meta.get('name'),meta.get('original_title'),meta.get('original_name'),*meta.get('_aliases',[]),*meta.get('_recognition_aliases',[])] if x]


def matches_names(value,aliases,year=None):
    known={key(x) for x in aliases if x}
    if key(value) in known:return True
    chunks=parts(value,year)
    # Every title component must be supported by this SAME work's aliases.
    # A matching Chinese prefix cannot excuse a contradictory English title.
    return bool(chunks) and all(key(x) in known for x in chunks)


def queries(value):
    chunks=parts(value)
    if len(chunks)<=1:return [value]
    preferred=sorted(chunks,key=lambda x:not bool(re.search('['+CJK+']',x)))
    return list(dict.fromkeys([*preferred,value]))[:3]


def alternative_aliases(meta,identity):
    """One cached provider metadata request on a real alias miss; no cloud I/O."""
    if identity.get('source','tmdb')!='tmdb':return
    if meta.get('_recognition_aliases_version')==2 and time.time()-float(meta.get('_recognition_aliases_checked_at',0))<86400:return
    rows=db.connectors('tmdb')
    if not rows:return
    kind='movie' if identity['media_type']=='movie' else 'tv'
    data=media.TMDB(rows[0]).get(kind+'/'+str(identity['media_id'])+'/alternative_titles')
    translations=media.TMDB(rows[0]).get(kind+'/'+str(identity['media_id'])+'/translations')
    values=data.get('titles') if kind=='movie' else data.get('results')
    if not isinstance(values,list):return
    aliases=list(dict.fromkeys(x.get('title') for x in values[:500] if isinstance(x,dict) and isinstance(x.get('title'),str) and 0<len(x['title'])<=200))
    for translation in translations.get('translations',[])[:500]:
        title=(translation.get('data') or {}).get('title' if kind=='movie' else 'name')
        if isinstance(title,str) and 0<len(title)<=200 and title not in aliases:aliases.append(title)
    patch={'_recognition_aliases':aliases,'_recognition_aliases_checked_at':int(time.time()),'_recognition_aliases_version':2}
    path=config.ROOT/'metadata'/digest(media.asset_key(identity))/'metadata.json'
    if path.is_file():
        with media.metadata_guard(identity):
            current=json.loads(path.read_text(encoding='utf-8'))
            saved=current.get('_identity',{})
            if str(saved.get('media_id'))==str(identity['media_id']) and saved.get('source','tmdb')==identity.get('source','tmdb'):
                media.atomic_write(path,json.dumps(current|patch,ensure_ascii=False,indent=2).encode())
    meta.update(patch)


def compatible(value,meta,identity):
    year=str(meta.get('release_date') or meta.get('first_air_date') or '')[:4]
    aliases=names(meta)
    if matches_names(value,aliases,year):return True
    alternative_aliases(meta,identity);aliases=names(meta)
    if identity.get('media_type')=='movie':
        # An explicit marketing suffix is accepted only when the entire base
        # already names this same movie; never trim sequels or arbitrary words.
        known={key(x) for x in aliases}
        for part in parts(value,year):
            base=re.sub(r'(?i)[ ._-]+the[ ._-]+movie$','',part)
            if base!=part and key(base) in known:aliases.append(part)
    return matches_names(value,aliases,year)


def sample(path):
    from pathlib import PurePosixPath
    p=PurePosixPath(path)
    return bool(re.fullmatch(r'(?i)(?:sample|trailer|preview|样片|预告片)(?:[ ._-]*\d+)?',p.stem) or p.parent.name.casefold() in ('sample','samples','trailers','样片','预告片') or re.search(r'(?i)(?:^|[ ._-])sample$',p.stem))


def notice(resource,reason):
    stamp=digest(json.dumps([resource['path'],resource['size'],resource['provider_hash'],resource['identity'],reason],sort_keys=True,ensure_ascii=False))
    with db.tx() as c:
        changed=c.execute("UPDATE resources SET labels=labels||%s WHERE id=%s AND path=%s AND size=%s AND provider_hash=%s AND labels->>'recognition_notice' IS DISTINCT FROM %s RETURNING id",(Jsonb({'recognition_notice':stamp}),resource['id'],resource['path'],resource['size'],resource['provider_hash'],stamp)).fetchone()
        if changed:db.audit('recognition_manual',reason,resource['id'],conn=c)
    return bool(changed)
