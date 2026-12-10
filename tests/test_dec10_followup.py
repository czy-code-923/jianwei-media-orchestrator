import time,uuid
from psycopg.types.json import Jsonb
from fastapi.testclient import TestClient
from orchestrator import db,sync,workflow,mirror_directories,queue_capacity,automation
from orchestrator.adapters import UpstreamError
from test_workflow import isolated,IDENT
from test_request_dispatch import request,client_login
from test_dec07_features import account


def test_explicit_release_is_separate_from_global_auto_and_preserves_ordered_hold():
 from orchestrator.api import app
 db.save_setting('request_dispatch',{'mode':'manual'})
 with db.tx() as c:
  sync.ingest(request('release'),c);sync.ingest(request('ordered',media_id=124),c)
  c.execute("UPDATE jobs SET context=context||'{\"candidate\":{\"id\":\"already selected\"}}' WHERE identity->>'media_id'='124'")
 with TestClient(app) as client:
  h=client_login(client)
  assert client.put('/api/sync/dispatch',headers=h,json={'mode':'auto'}).json()['released']==0
  result=client.put('/api/sync/dispatch',headers=h,json={'mode':'auto','release_waiting':True})
  assert result.status_code==200 and result.json()['released']==1
  assert client.put('/api/sync/dispatch',headers=h,json={'mode':'manual','release_waiting':True}).status_code==400
 with db.tx() as c:
  rows={r['identity']['media_id']:r for r in c.execute('SELECT * FROM jobs').fetchall()}
  assert rows[123]['state']=='searching' and not rows[123]['context']['dispatch_hold']
  assert rows[124]['state']=='blocked' and rows[124]['context']['dispatch_hold']


def test_deleted_upstream_request_does_not_starve_other_shared_request(monkeypatch):
 with db.tx() as c:
  sync.ingest(request('deleted'),c);sync.ingest(request('active'),c)
 class Upstream:
  def api(self,method,path,**kw):
   if path.endswith('media-worker'):return {}
   if path.endswith('media-requests'):return {'items':[],'has_next':False}
   if path.endswith('/deleted'):raise UpstreamError('missing',404)
   return request('active',revision=2)
 monkeypatch.setattr(db,'connectors',lambda *a:[{'id':uuid.uuid4()}])
 monkeypatch.setattr(sync,'adapter',lambda x:Upstream())
 sync.pull()
 with db.tx() as c:
  states={r['require_key']:r['status'] for r in c.execute('SELECT * FROM requests').fetchall()}
  assert states=={'deleted':'deleted','active':'accepted'}
  assert not c.execute('SELECT cancel_requested FROM jobs').fetchone()['cancel_requested']
  assert not c.execute("SELECT 1 FROM outbox WHERE require_key='deleted' AND sent_at IS NULL").fetchone()


def test_empty_directory_budget_is_dynamic_bounded_and_not_play_capacity():
 a=account();assert mirror_directories.target_count(a)==8
 a['config']['mirror_empty_directories']=12;assert mirror_directories.target_count(a)==12
 a['config']['play_max_concurrent']=20;assert mirror_directories.target_count(a)==12
 a['config']['mirror_empty_directories']=0;assert mirror_directories.target_count(a)==12
 a['config']['mirror_empty_directories']=100;assert mirror_directories.target_count(a)==24


def test_queue_distinguishes_waiting_jobs_from_zero_recognition_work():
 db.save_setting('request_dispatch',{'mode':'manual'})
 with db.tx() as c:sync.ingest(request('held'),c)
 workflow.create_job('ready',IDENT|{'media_id':456})
 result=queue_capacity.snapshot(automation.settings())
 assert result['waiting']=={'ready':1,'deferred':0,'held':1,'recognition_queued':0}
