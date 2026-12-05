import uuid
import pytest
from psycopg.types.json import Jsonb
from orchestrator import db,config,path_repair as repair,libraries,workflow,reconcile
from orchestrator.adapters import Deferred,UpstreamError,CloudObjectMissing,account_slot
from orchestrator.task_priority import operation
from test_workflow import isolated
from test_automation import resource,row
from test_sources_and_retention import source

IDENT={'source':'tmdb','media_id':223911,'media_type':'tv','season':1,'episode':169}
SHA='a'*40


def fixture(tmp_path,driver='115 Cloud'):
    cid=uuid.UUID(source('openlist',root='/drive',driver=driver))
    mapping=config.ROOT/'library/tv/Series/Season 01/Series.S01E169.strm'
    mapping.parent.mkdir(parents=True);mapping.write_text('internal source')
    rid=resource('/drive/old/Series.S01E169.mkv',IDENT,cid,SHA,mapped=True,labels={'library_path':str(mapping)})
    with db.tx() as c:c.execute('UPDATE resources SET available=false,missing_since=now() WHERE id=%s',(rid,))
    repair.enqueue(row(rid))
    with db.tx() as c:task=c.execute('SELECT * FROM resource_repairs').fetchone()
    account=next(x for x in db.connectors('openlist') if x['id']==cid)
    return rid,task,account,mapping


def test_error_signals_are_coalesced_and_terminal_cooldown(tmp_path):
    rid,task,account,mapping=fixture(tmp_path)
    assert not repair.enqueue(row(rid))
    with db.tx() as c:c.execute("UPDATE resource_repairs SET state='missing'")
    assert not repair.enqueue(row(rid))
    with db.tx() as c:c.execute("UPDATE resource_repairs SET updated_at=now()-interval '6 minutes'")
    assert repair.enqueue(row(rid))
    with db.tx() as c:assert c.execute('SELECT count(*) AS n FROM resource_repairs').fetchone()['n']==1


def test_new_move_or_mapping_version_bypasses_old_negative_cooldown(tmp_path):
    rid,task,account,mapping=fixture(tmp_path)
    with db.tx() as c:
        c.execute("UPDATE resource_repairs SET state='completed'")
        c.execute("UPDATE resources SET path='/drive/moved-again.mkv',mapping_version=mapping_version+1 WHERE id=%s",(rid,))
    assert repair.enqueue(row(rid))
    with db.tx() as c:
        t=c.execute('SELECT * FROM resource_repairs').fetchone()
        assert t['context']['observed_path']=='/drive/moved-again.mkv' and not t['context'].get('candidate')


def test_native_search_is_one_page_and_fuzzy_same_name_is_not_proof(tmp_path,monkeypatch):
    rid,task,account,mapping=fixture(tmp_path)
    from orchestrator import feeds
    calls=[]
    class Native:
        addition={'root_folder_id':'0'}
        def __init__(self,*a):pass
        def request(self,*a,**kw):
            calls.append((a,kw));return {'count':1000,'data':[{'fid':'12','cid':'22','n':'Series.S01E169.mkv','s':100,'sha':'b'*40}]}
    monkeypatch.setattr(feeds,'Share115',Native)
    assert repair.locate_native(task,row(rid),account) is None
    assert len(calls)==1 and calls[0][1]['params']['limit']==20
    assert not task['context']['lookup_complete'] and mapping.exists()


def test_stable_id_looks_up_renamed_file_and_keeps_root_boundary(tmp_path,monkeypatch):
    rid,task,account,mapping=fixture(tmp_path)
    from orchestrator import feeds
    with db.tx() as c:c.execute("UPDATE resources SET provider_file_id='12' WHERE id=%s",(rid,))
    calls=[]
    class Native:
        addition={'root_folder_id':'0'}
        def __init__(self,*a):pass
        def request(self,method,path,**kw):
            calls.append(path)
            if path.endswith('get_info'):return {'data':[{'fid':'12','cid':'22','n':'Renamed.mkv','s':100,'sha':SHA}]}
            return {'path':[{'cid':'0','name':'root'},{'cid':'22','name':'new'}]}
    monkeypatch.setattr(feeds,'Share115',Native)
    assert repair.locate_native(task,row(rid),account)=='/drive/new/Renamed.mkv'
    assert calls==['/files/get_info','/files']
    with pytest.raises(UpstreamError):repair.native_path(account,{'path':[{'cid':'999','name':'outside'}]},'a.mkv','0')


def test_move_rebinds_exact_resource_without_rewriting_strm_or_native_identity(tmp_path,monkeypatch):
    rid,task,account,mapping=fixture(tmp_path)
    original=mapping.read_bytes();before=row(rid)
    task['context']={'candidate':{'id':'12','sha1':SHA},'target':'/drive/new/renamed.mkv'}
    monkeypatch.setattr(repair,'locate_native',lambda *a:'/drive/new/renamed.mkv')
    class Drive:
        def __init__(self,*a):pass
        def stat(self,p):return {'size':100,'sha1':SHA}
    monkeypatch.setattr(repair,'OpenList',Drive)
    monkeypatch.setattr(repair,'refresh_parent',lambda *a:None)
    assert repair.perform(task,before,account)=='completed'
    after=row(rid)
    assert after['path']=='/drive/new/renamed.mkv' and after['available'] and after['provider_file_id']=='12'
    assert after['emby_item_id']==before['emby_item_id'] and after['emby_source_id']==before['emby_source_id']
    assert mapping.read_bytes()==original


def missing_drive(monkeypatch,listing=None):
    class Drive:
        def __init__(self,*a):pass
        def stat(self,p):raise CloudObjectMissing()
    monkeypatch.setattr(repair,'OpenList',Drive)
    monkeypatch.setattr(repair,'locate_native',lambda *a:None)
    monkeypatch.setattr(repair,'refresh_parent',lambda *a:listing or {'total':0,'content':[]})


def test_absent_file_is_reversibly_hidden_and_can_restore_same_strm(tmp_path,monkeypatch):
    rid,task,account,mapping=fixture(tmp_path);data=mapping.read_bytes();notified=[]
    missing_drive(monkeypatch)
    monkeypatch.setattr(repair,'notify',lambda path,kind:notified.append(kind))
    assert repair.perform(task,row(rid),account)=='missing'
    saved=row(rid);assert not mapping.exists() and not saved['available'] and saved['emby_item_id']=='native'
    quarantine=__import__('pathlib').Path(saved['labels']['mapping_quarantine'])
    assert quarantine.read_bytes()==data and notified==['Deleted']
    repair.restore_mapping(saved)
    assert mapping.read_bytes()==data and not quarantine.exists() and notified==['Deleted','Created']


@pytest.mark.parametrize('status',[401,403,409,429,500])
def test_upstream_errors_never_hide_or_move_mapping(tmp_path,monkeypatch,status):
    rid,task,account,mapping=fixture(tmp_path)
    def fail(*a):raise UpstreamError('upstream unavailable',status)
    monkeypatch.setattr(repair,'OpenList',lambda *a:None)
    monkeypatch.setattr(repair,'locate_native',fail)
    assert repair.one()
    assert mapping.exists()
    with db.tx() as c:
        t=c.execute('SELECT * FROM resource_repairs').fetchone()
        assert t['state']=='queued' and t['attempts']==1 and not t['context'].get('absence')


def test_partial_directory_snapshot_never_hides(tmp_path,monkeypatch):
    rid,task,account,mapping=fixture(tmp_path)
    missing_drive(monkeypatch,{'total':500,'content':[]})
    with pytest.raises(UpstreamError):repair.perform(task,row(rid),account)
    assert mapping.exists()


def test_confirmed_parent_removal_hides_only_owned_mapping(tmp_path,monkeypatch):
    rid,task,account,mapping=fixture(tmp_path)
    missing_drive(monkeypatch)
    def absent(*a):raise CloudObjectMissing()
    monkeypatch.setattr(repair,'refresh_parent',absent)
    monkeypatch.setattr(repair,'notify',lambda *a:None)
    assert repair.perform(task,row(rid),account)=='missing' and not mapping.exists()
    assert task['context']['parent_missing'] and task['context']['absence']


def test_fresh_absence_wins_over_stale_get_metadata(tmp_path,monkeypatch):
    rid,task,account,mapping=fixture(tmp_path)
    missing_drive(monkeypatch)
    class Stale:
        def __init__(self,*a):pass
        def stat(self,path):pytest.fail('fresh empty directory must not revive cached deleted file')
    monkeypatch.setattr(repair,'OpenList',Stale)
    monkeypatch.setattr(repair,'notify',lambda *a:None)
    assert repair.perform(task,row(rid),account)=='missing' and not mapping.exists()


def test_cross_mount_quarantine_and_restore_are_verified_copies(tmp_path,monkeypatch):
    from pathlib import Path
    import errno
    rid,task,account,mapping=fixture(tmp_path);original=mapping.read_bytes()
    actual=Path.replace
    def cross_device(self,target):
        if self==mapping or self.parent.name==str(rid):raise OSError(errno.EXDEV,'different filesystem')
        return actual(self,target)
    monkeypatch.setattr(Path,'replace',cross_device)
    missing_drive(monkeypatch);monkeypatch.setattr(repair,'notify',lambda *a:None)
    assert repair.perform(task,row(rid),account)=='missing' and not mapping.exists()
    repair.restore_mapping(row(rid));assert mapping.read_bytes()==original


def test_openlist_null_content_is_empty_only_with_explicit_zero_total(tmp_path):
    rid,task,account,mapping=fixture(tmp_path)
    class Drive:
        row=account;secret={}
        def path(self,p):return p
        def call(self,*a):return {'content':None,'total':0}
    result=repair.refresh_parent(task,Drive(),'/drive/empty/file.mkv')
    assert result=={'content':[],'total':0}


def test_deleted_episode_notifies_and_validates_known_ssd_season_only(tmp_path,monkeypatch):
    from orchestrator import adapters
    rid,task,account,mapping=fixture(tmp_path);source('emby');calls=[]
    class Reply:
        def json(self):return {'Items':[{'Type':'Episode','Path':str(mapping).replace(str(config.ROOT/'library'),'/media/jianwei'),'SeasonId':'season'}]}
    class Native:
        def __init__(self,*a):pass
        def api(self,*a,**kw):calls.append((a,kw));return Reply()
    monkeypatch.setattr(adapters,'Emby',Native)
    repair.notify(mapping,'Deleted')
    assert calls[0][0]==('POST','/Library/Media/Updated')
    refresh=next(c for c in calls if c[0][1]=='/Items/season/Refresh')
    assert refresh[1]['params']['MetadataRefreshMode']=='ValidationOnly'
    assert refresh[1]['params']['ReplaceAllMetadata']=='false'
    assert not any(c[0][1]=='/Library/Refresh' for c in calls)
    assert row(rid)['labels']['mapping_parent_id']=='season'


def test_native_validation_retry_never_repeats_cloud_lookup(tmp_path,monkeypatch):
    rid,task,account,mapping=fixture(tmp_path);task['context']['absence']=True
    monkeypatch.setattr(repair,'OpenList',lambda *a:pytest.fail('no repeated cloud lookup'))
    monkeypatch.setattr(repair,'notify',lambda *a:None)
    assert repair.perform(task,row(rid),account)=='missing'


def test_verified_equal_backup_keeps_shared_mapping(tmp_path,monkeypatch):
    rid,task,account,mapping=fixture(tmp_path)
    resource('/drive/backup/Series.mkv',IDENT,account['id'],SHA,mapped=True,labels={'library_path':str(mapping)})
    missing_drive(monkeypatch);monkeypatch.setattr(repair,'notify',lambda *a:pytest.fail('healthy shared mapping must stay'))
    assert repair.perform(task,row(rid),account)=='missing' and mapping.exists()


def test_deferred_repair_does_not_consume_attempts(tmp_path,monkeypatch):
    rid,task,account,mapping=fixture(tmp_path)
    def wait(*a):raise Deferred('playback priority',retry_after=15)
    monkeypatch.setattr(repair,'perform',wait)
    assert repair.one() and mapping.exists()
    with db.tx() as c:assert c.execute('SELECT attempts FROM resource_repairs').fetchone()['attempts']==0


def test_local_file_cannot_be_hidden_by_path_repair(tmp_path,monkeypatch):
    rid,task,account,mapping=fixture(tmp_path)
    real=mapping.with_suffix('.mp4');real.write_bytes(b'video')
    with db.tx() as c:c.execute('UPDATE resources SET labels=%s WHERE id=%s',(Jsonb({'library_path':str(real)}),rid))
    with pytest.raises(UpstreamError):repair.hide_mapping(task,row(rid))
    assert real.read_bytes()==b'video'


def test_live_manual_waiter_yields_background_but_never_playback(tmp_path):
    rid,task,account,mapping=fixture(tmp_path)
    with db.tx() as c:c.execute("INSERT INTO account_task_waiters VALUES(%s,%s,now()+interval '1 minute')",(uuid.uuid4(),account['id']))
    with pytest.raises(Deferred):
        with account_slot(account):pass
    with operation():
        with account_slot(account):pass
    with db.tx() as c:c.execute('UPDATE connectors SET next_allowed=now() WHERE id=%s',(account['id'],))
    with account_slot(account,'link'):pass
    with db.tx() as c:c.execute("INSERT INTO playback_demands(id,connector_id,expires_at) VALUES(%s,%s,now()+interval '1 minute')",(uuid.uuid4(),account['id']))
    with operation(),pytest.raises(Deferred):
        with account_slot(account):pass


def test_classified_share_reuses_verified_custom_series_and_season_folder(tmp_path,monkeypatch):
    cid=uuid.UUID(source('openlist',root='/drive'))
    resource('/drive/见微媒体库/国漫/仙逆 (2023) {tmdb-223911}/Season 1/Old.mkv',IDENT,cid,SHA,mapped=True)
    account=next(x for x in db.connectors('openlist') if x['id']==cid)
    assert libraries.cloud_directory(account,IDENT,{'_title':'仙逆','origin_country':['CN'],'genres':[16]},'Renegade Immortal')=='/drive/见微媒体库/国漫/仙逆 (2023) {tmdb-223911}/Season 1'
    assert libraries.cloud_directory(account,IDENT|{'season':2},{'_title':'仙逆','origin_country':['CN'],'genres':[16]},'仙逆').endswith('/仙逆 (2023) {tmdb-223911}/Season 02')


def test_unknown_show_defaults_to_its_category_without_cloud_scan(tmp_path):
    cid=uuid.UUID(source('openlist',root='/drive'));account=next(x for x in db.connectors('openlist') if x['id']==cid)
    assert libraries.cloud_directory(account,IDENT,{'origin_country':['CN'],'genres':[16]},'仙逆')=='/drive/见微媒体库/国漫/仙逆/Season 01'
