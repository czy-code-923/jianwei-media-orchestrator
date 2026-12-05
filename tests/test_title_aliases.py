import uuid,time
import pytest
from psycopg.types.json import Jsonb
from orchestrator import db,media,recognition,metadata_policy,automation,title_identity as titles
from test_workflow import isolated
from test_automation import resource,row
from test_sources_and_retention import source


@pytest.mark.parametrize('value,aliases,year',[
 ('抓娃娃 Successor',['抓娃娃','Successor'],2024),
 ('抓娃娃.Successor.2024.2160p.WEB-DL.H265.HQ.DV.DDP5.1',['抓娃娃','Successor'],2024),
 ('[抓娃娃][Successor][2024][4K]',['抓娃娃','Successor'],2024),
 ('头脑特工队2 Inside Out 2',['头脑特工队2','Inside Out 2'],2024),
 ('Successor 抓娃娃',['抓娃娃','Successor'],2024),
 ('Deadpool and Wolverine',['Deadpool & Wolverine'],2024),
 ('神鬼对决 Troll Factory',['神鬼對決','Troll Factory'],2024),
 ('18×2 Beyond Youthful Days',['18x2 Beyond Youthful Days'],2024),
 ('Kalki 2898 AD Hindi',['Kalki 2898-AD'],2024),
 ('2024 最后一场战斗',['最后一场战斗'],2024),
 ('2001 A Space Odyssey',['2001: A Space Odyssey'],1968),
 ('1917',['1917'],2019),
 ('모가디슈 Escape from Mogadishu',['모가디슈','Escape from Mogadishu'],2021),
 ('劇場版 鬼滅の刃 Demon Slayer',['劇場版 鬼滅の刃','Demon Slayer'],2020),
 ('पटना शुक्ला',['पटना शुक्ला'],2024)])
def test_verified_multilingual_alias_equivalence(value,aliases,year):
 assert titles.matches_names(value,aliases,year)


@pytest.mark.parametrize('value,aliases',[
 ('抓娃娃 Avatar',['抓娃娃','Successor']),('头脑特工队 Inside Out 2',['头脑特工队','Inside Out']),
 ('Aliens',['Alien']),('仙逆传',['仙逆']),('Johnny English',['Johnny']),
 ('The Other Film',['Film']),('2023 最后一场战斗',['最后一场战斗'])])
def test_real_conflicts_sequels_and_substrings_stay_blocked(value,aliases):
 assert not titles.matches_names(value,aliases,2024)


def test_real_reported_name_passes_without_fetching_another_provider(monkeypatch):
 rid=resource('/drive/抓娃娃/抓娃娃.Successor.2024.2160p.WEB-DL.H265.HQ.DV.DDP5.1.mkv')
 monkeypatch.setattr(metadata_policy,'match',lambda *a:({'source':'tmdb','media_id':1299537},''))
 monkeypatch.setattr(media,'metadata',lambda *a:{'id':1299537,'_title':'抓娃娃','title':'抓娃娃','_aliases':['Successor'],'release_date':'2024-07-13'})
 monkeypatch.setattr(titles,'alternative_aliases',lambda *a:pytest.fail('known bilingual aliases need no extra requests'))
 result=recognition.identify(row(rid))
 assert result['state']=='matched' and result['identity']['media_id']==1299537


def test_wrong_english_component_is_not_excused_by_matching_chinese(monkeypatch):
 rid=resource('/drive/抓娃娃/抓娃娃.Avatar.2024.2160p.mkv')
 monkeypatch.setattr(metadata_policy,'match',lambda *a:({'source':'tmdb','media_id':1299537},''))
 monkeypatch.setattr(media,'metadata',lambda *a:{'_title':'抓娃娃','_aliases':['Successor'],'release_date':'2024-07-13','_recognition_aliases_checked_at':int(time.time()),'_recognition_aliases_version':2})
 assert recognition.identify(row(rid))['state']=='manual'


def test_sample_file_skips_without_matching_or_scraping(monkeypatch):
 rid=resource('/drive/Film/Sample.mkv')
 monkeypatch.setattr(media,'metadata',lambda *a:pytest.fail('sample must not scrape'))
 assert recognition.identify(row(rid))['state']=='skipped' and not row(rid)['identity']


def test_bilingual_without_parent_searches_using_bounded_component_queries(monkeypatch):
 source('tmdb');queries=[]
 def search(query,*a):
  queries.append(query);return {'items':[{'id':1299537,'title':'抓娃娃','release_date':'2024-07-13'}]}
 monkeypatch.setattr(metadata_policy.catalog,'search',search)
 monkeypatch.setattr(media,'metadata',lambda *a:{'_title':'抓娃娃','_aliases':['Successor']})
 ident,_=metadata_policy.match({'title':'抓娃娃 Successor','media_type':'movie','year':2024})
 assert ident['media_id']==1299537 and queries==['抓娃娃']


def test_alternative_alias_request_is_bounded_and_cached(monkeypatch):
 source('tmdb');calls=[]
 monkeypatch.setattr(media.TMDB,'__init__',lambda self,*a:None)
 def get(self,path):
  calls.append(path)
  return {'titles':[{'title':'Mu Zhong Wu Ren'}]} if path.endswith('alternative_titles') else {'translations':[{'data':{'title':'目中無人'}}]}
 monkeypatch.setattr(media.TMDB,'get',get)
 meta={'_title':'目中无人','_aliases':['Eye for an Eye'],'release_date':'2022-09-10'}
 identity={'source':'tmdb','media_id':983311,'media_type':'movie'}
 assert titles.compatible('Mu Zhong Wu Ren',meta,identity)
 assert titles.compatible('Other alias',meta,identity) is False
 assert calls==['movie/983311/alternative_titles','movie/983311/translations']


def test_manual_notice_is_once_per_unchanged_resource_and_reason():
 rid=resource('/drive/ambiguous.mkv');r=row(rid)
 assert titles.notice(r,'真实冲突') and not titles.notice(r,'真实冲突')
 with db.tx() as c:c.execute('UPDATE resources SET path=%s WHERE id=%s',('/drive/moved.mkv',rid))
 assert titles.notice(row(rid),'真实冲突')
 with db.tx() as c:assert c.execute("SELECT count(*) AS n FROM audit WHERE category='recognition_manual'").fetchone()['n']==2


def test_localized_provider_titles_can_resolve_regional_translation(monkeypatch):
 source('tmdb');calls=[]
 monkeypatch.setattr(media.TMDB,'__init__',lambda self,*a:None)
 def get(self,path):
  calls.append(path)
  return {'titles':[]} if path.endswith('alternative_titles') else {'translations':[{'iso_639_1':'zh','iso_3166_1':'TW','data':{'title':'神鬼對決'}}]}
 monkeypatch.setattr(media.TMDB,'get',get)
 meta={'_title':'网军部队','_aliases':['Troll Factory'],'release_date':'2024-03-27'}
 identity={'source':'tmdb','media_id':1007127,'media_type':'movie'}
 assert titles.compatible('神鬼对决 Troll Factory',meta,identity)
 assert not titles.compatible('神鬼对决 Avatar',meta,identity)
 assert len(calls)==2


def test_alerts_ignore_resolved_recognition_history(monkeypatch):
 from orchestrator import notifications
 from orchestrator.security import seal
 done=resource('/drive/done.mkv');pending=resource('/drive/pending.mkv')
 with db.tx() as c:
  for rid,state in [(done,'matched'),(pending,'manual')]:
   c.execute('UPDATE resources SET labels=%s WHERE id=%s',(Jsonb({'recognition':{'state':state,'reason':'冲突'}}),rid))
   db.audit('recognition_manual','冲突',rid,conn=c)
 db.save_setting('automation',{'alert_enabled':True,'admin_chat_id':'123456'})
 db.save_setting('notification_secret',seal({'token':'fixture'}));sent=[]
 monkeypatch.setattr(notifications,'bot_call',lambda *a:sent.append(a))
 assert automation.alert_one() and len(sent)==1
 assert sent[0][2]['text'].count('[recognition_manual]')==1
