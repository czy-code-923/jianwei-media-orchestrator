"""Refresh public tracker identity facts, not tracker scraping implementations."""
import io,json,re,tarfile,urllib.request
from pathlib import Path

COMMIT='f9489375327903e70460d22f63ec494e208970f4'
URL='https://codeload.github.com/Jackett/Jackett/tar.gz/'+COMMIT

def scalar(text,key):
    match=re.search(r'^'+re.escape(key)+r':\s*(.+)$',text,re.M)
    return match[1].strip().strip('\"\'') if match else ''

def build():
    with urllib.request.urlopen(URL,timeout=90) as response:raw=response.read(64*1024*1024+1)
    if len(raw)>64*1024*1024:raise ValueError('Catalog source archive exceeds budget')
    items=[]
    with tarfile.open(fileobj=io.BytesIO(raw),mode='r:gz') as archive:
        for member in archive:
            if '/src/Jackett.Common/Definitions/' not in member.name or not member.name.endswith('.yml') or member.size>262144:continue
            text=archive.extractfile(member).read().decode('utf-8-sig')
            kind=scalar(text,'type')
            if kind not in ('private','semi-private'):continue
            sid=scalar(text,'id');name=scalar(text,'name')
            if not sid or not name:continue
            link=re.search(r'^links:\s*\n\s+-\s+(https://[^\s\"\']+)',text,re.M)
            items.append({'id':sid,'name':name,'homepage':link[1] if link else '', 'language':scalar(text,'language'),'type':kind,'aliases':['观众'] if sid=='audiences' else []})
    if not any(x['id']=='audiences' for x in items):raise ValueError('Audiences missing from upstream catalog')
    result={'source':'Jackett public tracker identity metadata','source_url':'https://github.com/Jackett/Jackett','source_commit':COMMIT,'items':sorted(items,key=lambda x:x['id'])}
    path=Path(__file__).resolve().parents[1]/'orchestrator/tracker_catalog.json'
    path.write_text(json.dumps(result,ensure_ascii=False,indent=2)+'\n',encoding='utf-8')
    print('tracker_catalog_entries',len(items))

if __name__=='__main__':build()
