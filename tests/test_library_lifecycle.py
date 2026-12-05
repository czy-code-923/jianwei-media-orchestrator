import time,uuid
import pytest
from psycopg.types.json import Jsonb
from orchestrator import db,libraries,config
from orchestrator.adapters import UpstreamError,Deferred,CloudObjectMissing
from test_workflow import isolated

@pytest.mark.parametrize('identity,meta,expected',[
 ({'media_type':'tv'},{'genres':['纪录片'],'origin_country':['CN']},'documentary'),
 ({'media_type':'movie'},{'genres':[99]},'documentary'),
 ({'media_type':'tv'},{'genres':['99']},'documentary'),
 ({'media_type':'tv'},{'genres':['Animation'],'original_language':'zh-CN'},'chinese_animation'),
 ({'media_type':'tv'},{'genres':[{'id':'16'}],'original_language':'ja-JP'},'japanese_animation'),
 ({'media_type':'tv'},{'genres':['다큐멘터리'],'country':'South Korea'},'documentary'),
 ({'media_type':'tv'},{'genres':['Talk Show'],'original_language':'ko'},'variety'),
 ({'media_type':'movie'},{'production_countries':[{'name':'China'}]},'chinese_movies'),
 ({'media_type':'movie'},{'original_language':'en-US'},'western_movies'),
 ({'media_type':'movie'},{'original_language':'en','origin_country':['IN']},'other_movies'),
 ({'media_type':'tv'},{'country':'UK'},'western_tv'),
 ({'media_type':'tv'},{'country':'DEU'},'western_tv'),
 ({'media_type':'tv'},{'country':'JPN'},'japanese_tv'),
 ({'media_type':'movie','category':'documentary_tv'},{},'documentary'),
])
def test_classification_normalizes_sources_without_guessing_title(identity,meta,expected):
 assert libraries.classify(identity,meta)==expected

def test_manual_category_must_match_native_media_kind():
 with pytest.raises(UpstreamError):libraries.classify({'media_type':'movie','category':'chinese_tv'})
 with pytest.raises(UpstreamError):libraries.classify({'media_type':'tv','category':'music'})
 with pytest.raises(UpstreamError):libraries.classify({})
 with pytest.raises(UpstreamError):libraries.classify({'media_type':'tv','category':'unknown'})

def test_deleted_library_keeps_cloud_files_and_waits_for_binding(monkeypatch):
 db.save_setting('library_catalog_live',[{'id':'old','name':'纪录片','paths':['/media/jianwei/catalog/documentary'],'type':''}])
 libraries.record_catalog([{'ItemId':'other','Name':'国漫','Locations':['/media/jianwei/catalog/chinese_animation'],'CollectionType':'tvshows'}])
 assert 'old' in db.setting('library_catalog_retired')
 account={'id':uuid.uuid4(),'config':{'root':'/drive'},'kind':'openlist'}
 db.save_setting('cloud_folders:'+str(account['id']),{'old':'/drive/见微媒体库/纪录片','other':'/drive/见微媒体库/国漫'})
 monkeypatch.setattr(db,'connectors',lambda kind=None,**k:[{'id':'emby'}] if kind=='emby' else [account])
 def forbidden(*args,**kwargs):raise AssertionError('Removed library performed cloud IO')
 monkeypatch.setattr('orchestrator.adapters.OpenList',forbidden)
 assert libraries.sync_one()
 assert db.setting('cloud_folders_retired:'+str(account['id']))['old']=='/drive/见微媒体库/纪录片'
 with pytest.raises(Deferred):libraries.location({'media_type':'tv','category':'documentary'},{},'kept')

def test_transient_empty_catalog_is_not_mass_deletion(monkeypatch):
 initial=[{'ItemId':'doc','Name':'纪录片','Locations':['/media/jianwei/catalog/documentary'],'CollectionType':''}]
 libraries.record_catalog(initial)
 with pytest.raises(Deferred):libraries.record_catalog([])
 with pytest.raises(Deferred):libraries.record_catalog([])
 assert len(db.setting('library_catalog_live'))==1 and not db.setting('library_catalog_retired')
 db.save_setting('library_catalog_empty_seen',time.time()-901)
 libraries.record_catalog([])
 assert not db.setting('library_catalog_live') and 'doc' in db.setting('library_catalog_retired')

@pytest.mark.parametrize('status',[403,429,500,0])
def test_ensure_directory_does_not_mutate_on_ambiguous_errors(status):
 class Cloud:
  cfg={'root':'/cloud'}
  def stat(self,p):raise UpstreamError('temporary',status)
  def call(self,*args):raise AssertionError('Unsafe mkdir')
 with pytest.raises(UpstreamError):libraries.ensure_directory(Cloud(),'/cloud/new')

def test_only_confirmed_missing_directory_is_created():
 class Cloud:
  cfg={'root':'/cloud'}
  made=[]
  def stat(self,p):raise CloudObjectMissing()
  def call(self,operation,body):self.made.append((operation,body))
 cloud=Cloud();libraries.ensure_directory(cloud,'/cloud/new')
 assert cloud.made==[('mkdir',{'path':'/cloud/new'})]

def test_explicit_binding_uses_owned_ssd_and_cloud_name():
 libraries.record_catalog([{'ItemId':'new','Name':'自然世界','Locations':['/media/jianwei/custom/nature'],'CollectionType':''}])
 db.save_setting('library_bindings',{'documentary':'new'})
 identity={'media_type':'tv','category':'documentary'}
 assert libraries.location(identity,{},'Title')==config.ROOT/'library/custom/nature/Title'
 assert libraries.cloud_directory({'config':{'root':'/drive'}},identity,{},'Title')=='/drive/见微媒体库/自然世界/Title'

def test_live_binding_checks_media_kind_and_path_escape():
 libraries.record_catalog([{'ItemId':'new','Name':'我的电影','Locations':['/media/jianwei/custom/movies'],'CollectionType':'movies'}])
 db.save_setting('library_bindings',{'chinese_tv':'new'})
 with pytest.raises(Deferred):libraries.location({'media_type':'tv'},{'origin_country':['CN']},'Title')
 libraries.record_catalog([{'ItemId':'new','Name':'我的电影','Locations':['/media/jianwei/../../outside'],'CollectionType':'movies'}])
 db.save_setting('library_bindings',{'chinese_movies':'new'})
 with pytest.raises(Deferred):libraries.location({'media_type':'movie'},{'origin_country':['CN']},'Title')


def test_removed_folder_detaches_native_ids_without_deleting_resources():
 old='/media/jianwei/catalog/documentary'
 libraries.record_catalog([{'ItemId':'doc','Name':'纪录片','Locations':[old],'CollectionType':''}])
 rid=uuid.uuid4();kept=uuid.uuid4();path=str(config.ROOT/'library/catalog/documentary/Title/Episode.strm')
 with db.tx() as c:
  for ident,local in [(rid,path),(kept,str(config.ROOT/'library/custom/nature/Title/Episode.strm'))]:
   c.execute("INSERT INTO resources(id,asset_key,path,size,identity,emby_item_id,emby_source_id,verified_at,labels) VALUES(%s,%s,%s,100,'{}','123','source',now(),%s)",(ident,str(ident),'/cloud/'+str(ident)+'.mkv',Jsonb({'library_path':local})))
 # Same library ID but its managed folder was removed: same safety rule.
 libraries.record_catalog([{'ItemId':'doc','Name':'纪录片','Locations':['/media/jianwei/custom/nature'],'CollectionType':''}])
 with db.tx() as c:
  detached=c.execute('SELECT * FROM resources WHERE id=%s',(rid,)).fetchone()
  retained=c.execute('SELECT * FROM resources WHERE id=%s',(kept,)).fetchone()
 assert detached['available'] and detached['emby_item_id']==''
 assert detached['labels']['previous_emby_item_id']=='123' and detached['labels']['library_detached']=='doc'
 assert retained['emby_item_id']=='123' and 'library_detached' not in retained['labels']
