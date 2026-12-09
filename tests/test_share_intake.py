import uuid
import pytest
from fastapi import HTTPException
from fastapi.testclient import TestClient
from psycopg.types.json import Jsonb
from orchestrator import db,config,feeds,share_intake as intake
from orchestrator.security import seal,unseal,GuardError
from orchestrator.adapters import UpstreamError,Deferred
from test_workflow import isolated

LINK='https://115cdn.com/s/fixture123?password=abcd'

def account(driver='115 Cloud',root='/drive'):
 cid=uuid.uuid4()
 with db.tx() as c:c.execute("INSERT INTO connectors(id,kind,name,enabled,config,secret) VALUES(%s,'openlist','fixture',true,%s,%s)",(cid,Jsonb({'root':root,'driver':driver,'url':'https://example.com'}),seal({'token':'test'})))
 return cid

def item(**kwargs):
 cid=account();result=intake.submit(intake.Intake(url=LINK,account_id=cid,title_hint='吞噬星空',**kwargs));fid=uuid.UUID(result['id'])
 with db.tx() as c:
  feed=c.execute('SELECT * FROM feeds WHERE id=%s',(fid,)).fetchone()
 feeds.record_entry(feed,{'title':'251 4K.mkv','size':100},{'fid':'123','source_name':'251 4K.mkv','share_code':'fixture123','receive_code':'abcd'})
 with db.tx() as c:entry=c.execute('SELECT * FROM feed_entries').fetchone()
 return feed,entry|{'config':feed['config'],'kind':'share','feed_name':feed['name']}

def test_nested_chat_link_normalized_and_secret_not_public():
 wrapped='[https://115cdn.com/s/fixture123?password=abcd\\](https://115cdn.com/s/fixture123?password=abcd)'
 assert intake.normalize_link(wrapped)[0]==LINK
 with pytest.raises(HTTPException):intake.normalize_link('https://example.com/rss')
 with pytest.raises(HTTPException):intake.normalize_link('https://115cdn.com:8888/s/fixture123')

def test_submit_is_durable_idempotent_and_does_not_mutate_cloud(monkeypatch):
 cid=account();body=intake.Intake(url=LINK,account_id=cid)
 first=intake.submit(body);second=intake.submit(body)
 assert first['id']==second['id'] and second['skipped']
 with db.tx() as c:
  row=c.execute('SELECT * FROM feeds').fetchone()
 assert LINK not in row['secret'] and unseal(row['secret'])['url']==LINK
 assert row['manual_requested'] and not row['enabled'] and row['config']['destination_path']=='/drive/Inbox'

def test_account_provider_and_path_boundaries_are_enforced():
 cid=account('Quark')
 with pytest.raises(HTTPException):intake.submit(intake.Intake(url=LINK,account_id=cid))
 cid=account()
 with pytest.raises(HTTPException):intake.submit(intake.Intake(url=LINK,account_id=cid,path='/other'))

def test_resubmitting_deleted_record_creates_one_new_record():
 cid=account();body=intake.Intake(url=LINK,account_id=cid)
 first=intake.submit(body)
 with db.tx() as c:c.execute("UPDATE feeds SET config=config||'{\"deleted\":true}' WHERE id=%s",(uuid.UUID(first['id']),))
 second=intake.submit(body);third=intake.submit(body)
 assert first['id']!=second['id'] and second['id']==third['id'] and third['skipped']

def test_numeric_episode_resolves_only_with_context_and_exact_season(monkeypatch):
 feed,entry=item()
 monkeypatch.setattr(intake.metadata_policy,'match',lambda p:({'source':'tmdb','media_id':123},''))
 meta={'_title':'吞噬星空','_seasons':[{'season_number':1,'episodes':[{'episode_number':251}]}]}
 monkeypatch.setattr(intake.media,'metadata',lambda *a:meta)
 ident,_=intake.resolve_entry(entry);assert ident['season']==1 and ident['episode']==251 and ident['media_type']=='tv'
 meta['_seasons'].append({'season_number':2,'episodes':[{'episode_number':251}]})
 assert intake.resolve_entry(entry)[0] is None
 entry['config']=entry['config']|{'title_hint':''}
 assert intake.resolve_entry(entry)[0] is None

def test_retry_hint_keeps_other_workflows_and_rss_separate():
 from orchestrator.api import app
 feed,entry=item()
 with db.tx() as c:
  c.execute("UPDATE feed_entries SET state='review',error='ambiguous' WHERE id=%s",(entry['id'],))
  c.execute("INSERT INTO feeds(id,name,kind,provider,secret) VALUES(%s,'rss','rss','rss','')",(uuid.uuid4(),))
 with TestClient(app) as client:
  headers={'X-JW-Intent':'admin'};password=(config.ROOT/'initial-admin.txt').read_text().strip()
  assert client.post('/api/login',headers=headers,json={'username':'admin','password':password}).status_code==200
  assert len(client.get('/api/feeds?kind=share').json()['items'])==1
  assert len(client.get('/api/feeds?kind=rss').json()['items'])==1
  result=client.post('/api/shares/'+str(feed['id'])+'/resolve',headers=headers,json={'title_hint':'吞噬星空'})
  assert result.status_code==200
 with db.tx() as c:row=c.execute('SELECT * FROM feed_entries WHERE id=%s',(entry['id'],)).fetchone()
 assert row['state']=='pending' and row['manual_run'] and row['attempts']==0

def test_scan_wait_preserves_manual_intent_without_error_count(monkeypatch):
 feed,entry=item()
 monkeypatch.setattr(feeds,'scan',lambda f:(_ for _ in ()).throw(Deferred('播放优先',retry_after=15)))
 assert feeds.one(manual_only=True)
 with db.tx() as c:row=c.execute('SELECT * FROM feeds').fetchone()
 assert row['manual_requested'] and row['failures']==0

def test_transfer_rate_limit_wait_does_not_consume_retries(monkeypatch):
 feed,entry=item()
 monkeypatch.setattr(feeds,'transfer_entry',lambda f:(_ for _ in ()).throw(Deferred('播放优先',retry_after=15)))
 assert feeds.transfer_one(manual_only=True)
 with db.tx() as c:row=c.execute('SELECT * FROM feed_entries').fetchone()
 assert row['attempts']==0 and row['state']=='pending' and row['lease_until'] is None

@pytest.mark.parametrize('status',[403,429,500])
def test_remote_errors_never_trigger_receive_or_mkdir(monkeypatch,status):
 feed,entry=item();entry['config']=entry['config']|{'auto_recognize':False}
 class Provider:
  def __init__(self,row):pass
  def destination(self,f):return '0','/drive/Inbox'
  def receive(self,*a,**k):pytest.fail('unexpected cloud write')
 class Drive:
  def __init__(self,row):pass
  def stat(self,p):raise UpstreamError('temporary',status)
 monkeypatch.setattr(feeds,'Share115',Provider);monkeypatch.setattr(feeds,'OpenList',Drive)
 with pytest.raises(UpstreamError):feeds.transfer_entry(entry)

def test_ambiguous_identity_enters_review_without_transfer(monkeypatch):
 feed,entry=item()
 monkeypatch.setattr(intake,'resolve_entry',lambda e:(None,'请补充作品名'))
 monkeypatch.setattr(feeds,'Share115',lambda row:pytest.fail('identity unresolved; must not transfer'))
 feeds.transfer_entry(entry)
 with db.tx() as c:row=c.execute('SELECT * FROM feed_entries').fetchone()
 assert row['state']=='review' and row['error']=='请补充作品名'

def test_network_timeout_after_receive_intent_is_not_replayed(monkeypatch):
 feed,entry=item();entry['config']=entry['config']|{'auto_recognize':False}
 calls=[]
 class Provider:
  def __init__(self,row):pass
  def destination(self,f):return '0','/drive/Inbox'
  def receive(self,*a,before_send=None,**k):
   before_send();calls.append('receive');raise UpstreamError('timeout')
 class Drive:
  def __init__(self,row):pass
  def stat(self,p):raise UpstreamError('not found',404)
  def path(self,p):return p
  secret={}
  def call(self,*a,**k):return {'content':[]}
 monkeypatch.setattr(feeds,'Share115',Provider);monkeypatch.setattr(feeds,'OpenList',Drive)
 with pytest.raises(UpstreamError):feeds.transfer_entry(entry)
 with db.tx() as c:fresh=c.execute('SELECT * FROM feed_entries').fetchone()
 feeds.transfer_entry(fresh|{'config':entry['config'],'kind':'share','feed_name':feed['name']})
 assert calls==['receive'] and fresh['state']=='transferring'

def test_receive_intent_is_not_written_while_playback_has_priority(monkeypatch):
 cid=account();row=db.connectors('openlist')[0]
 with db.tx() as c:c.execute("INSERT INTO playback_demands(id,connector_id,expires_at) VALUES(%s,%s,now()+interval '1 minute')",(uuid.uuid4(),cid))
 provider=object.__new__(feeds.Share115);provider.row=row;provider.cookie='fixture';provider.priority=False
 monkeypatch.setattr(feeds,'endpoint',lambda *a:None)
 called=[]
 with pytest.raises(Deferred):provider.receive({'share_code':'fixture','receive_code':'code'},'123','0',before_send=lambda:called.append(True))
 assert called==[]

def test_custom_destination_resolves_under_account_root_without_creating(monkeypatch):
 feed,entry=item(path='/drive/Chosen')
 provider=object.__new__(feeds.Share115);provider.row=db.connectors('openlist')[0];provider.addition={'root_folder_id':'42'}
 calls=[]
 def request(method,path,**kw):
  calls.append((method,path,kw));return {'data':[{'n':'Chosen','cid':'100'}]}
 provider.request=request
 assert provider.destination(feed)==('100','/drive/Chosen')
 assert len(calls)==1 and calls[0][2]['params']['cid']=='42'

def test_scheduled_scan_continuation_retains_manual_flag(monkeypatch):
 feed,entry=item()
 def scan(f):
  with db.tx() as c:c.execute('UPDATE feeds SET config=config||%s WHERE id=%s',(Jsonb({'scan_queue':[{'cid':'10','offset':0}]}),f['id']))
  return 30
 monkeypatch.setattr(feeds,'scan',scan)
 assert feeds.one(manual_only=True)
 with db.tx() as c:row=c.execute('SELECT * FROM feeds').fetchone()
 assert row['manual_requested'] and not row['enabled']

def test_new_account_file_does_not_reuse_completed_title_only_job(monkeypatch):
 from orchestrator import workflow
 feed,entry=item();ident={'source':'tmdb','media_id':123,'media_type':'movie'}
 old=workflow.create_job('old account',ident)
 with db.tx() as c:c.execute("UPDATE jobs SET state='completed' WHERE id=%s",(old['id'],))
 entry['identity']=ident;entry['state']='transferring';entry['config']=entry['config']|{'auto_recognize':False}
 class Provider:
  def __init__(self,row):pass
  def destination(self,f):return '0','/drive/Inbox'
 class Drive:
  def __init__(self,row):pass
  def stat(self,p):return {'size':100,'is_dir':False,'hash_info':{'sha1':'a'*40}}
 monkeypatch.setattr(feeds,'Share115',Provider);monkeypatch.setattr(feeds,'OpenList',Drive)
 monkeypatch.setattr(feeds.media,'metadata',lambda *a:{'_title':'fixture'})
 feeds.transfer_entry(entry)
 with db.tx() as c:
  saved=c.execute('SELECT * FROM feed_entries').fetchone()
  job=c.execute('SELECT * FROM jobs WHERE id=%s',(saved['job_id'],)).fetchone()
  resource=c.execute('SELECT * FROM resources').fetchone()
 assert job['id']!=old['id'] and job['state']=='verifying' and '@resource:' in job['asset_key']
 assert resource['provider_hash']=='a'*40


def test_manual_intake_gets_next_slot_ahead_of_background_work():
 from orchestrator import workflow
 bg=workflow.create_job('background',{'source':'tmdb','media_id':123,'media_type':'movie'})
 manual=workflow.create_job('manual',{'source':'tmdb','media_id':124,'media_type':'movie'})
 with db.tx() as c:c.execute("UPDATE jobs SET context=jsonb_build_object('manual_run',true) WHERE id=%s",(manual['id'],))
 assert workflow.claim('manual-priority')['id']==manual['id']
 assert workflow.claim('background-still-runs')['id']==bg['id']


def test_automatic_recognition_never_demotes_existing_manual_job(monkeypatch):
 from orchestrator import workflow,recognition
 cid=account();ident={'source':'tmdb','media_id':123,'media_type':'movie'}
 rid=workflow.save_resource({'identity':ident},cid,'/drive/Inbox/Film.mkv',100)
 job=workflow.create_job('manual',ident,resource_id=rid)
 with db.tx() as c:c.execute("UPDATE jobs SET context=jsonb_build_object('manual_run',true),state='verifying' WHERE id=%s",(job['id'],))
 recognition.submit(recognition.AutoOrganize(ids=[rid]),automatic=True)
 monkeypatch.setattr(recognition,'identify',lambda *a:{'state':'matched'})
 monkeypatch.setattr(recognition,'queue_resource',lambda *a:{'id':str(job['id']),'skipped':True,'message':'already queued'})
 assert recognition.one()
 with db.tx() as c:saved=c.execute('SELECT context FROM jobs WHERE id=%s',(job['id'],)).fetchone()['context']
 assert saved['manual_run'] and not saved.get('automatic_origin')


def test_share_handoff_does_not_overwrite_a_job_acquired_by_another_worker(monkeypatch):
 from orchestrator import workflow
 feed,entry=item();ident={'source':'tmdb','media_id':123,'media_type':'movie'}
 entry['identity']=ident;entry['state']='transferring';entry['config']=entry['config']|{'auto_recognize':False}
 class Provider:
  def __init__(self,row):pass
  def destination(self,f):return '0','/drive/Inbox'
 class Drive:
  def __init__(self,row):pass
  def stat(self,p):return {'size':100,'is_dir':False,'hash_info':{'sha1':'b'*40}}
 monkeypatch.setattr(feeds,'Share115',Provider);monkeypatch.setattr(feeds,'OpenList',Drive)
 original=workflow.create_job
 def reserved(*a,**kw):
  assert kw['hold_for_dispatch'] is True
  job=original(*a,**kw)
  assert job['state']=='blocked'
  with db.tx() as c:c.execute("UPDATE jobs SET state='verifying',context=%s,lease_owner='another',lease_until=now()+interval '2 minutes' WHERE id=%s",(Jsonb({'files':[{'name':'preserve'}],'manual_run':True}),job['id']))
  return job
 monkeypatch.setattr(workflow,'create_job',reserved)
 monkeypatch.setattr(feeds.media,'metadata',lambda *a:{'_title':'fixture'})
 feeds.transfer_entry(entry)
 with db.tx() as c:job=c.execute('SELECT * FROM jobs').fetchone()
 assert job['context']['files']==[{'name':'preserve'}] and job['context']['manual_run']
 assert job['lease_owner']=='another'


def test_recover_handoff_uses_durable_manual_intent_and_preserves_lease():
 from orchestrator import workflow
 feed,entry=item();ident={'source':'tmdb','media_id':123,'media_type':'movie'}
 job=workflow.create_job('manual share',ident)
 with db.tx() as c:
  c.execute("UPDATE jobs SET state='verifying',context=%s,lease_owner='current',lease_until=now()+interval '2 minutes' WHERE id=%s",(Jsonb({'automatic_origin':True,'files':[{'path':'keep'}]}),job['id']))
  c.execute("UPDATE feed_entries SET state='importing',job_id=%s,manual_run=true WHERE id=%s",(job['id'],entry['id']))
 assert intake.recover_manual_handoffs()==1 and intake.recover_manual_handoffs()==0
 with db.tx() as c:saved=c.execute('SELECT * FROM jobs WHERE id=%s',(job['id'],)).fetchone()
 assert saved['state']=='verifying' and saved['lease_owner']=='current'
 assert saved['context']=={'manual_run':True,'files':[{'path':'keep'}]}
