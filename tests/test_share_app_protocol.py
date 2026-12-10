import time,uuid
import pytest
from pydantic import ValidationError
from orchestrator import db,replicas,share_mirrors
from orchestrator.feeds import Share115
from orchestrator.adapters import Deferred
from test_workflow import isolated
from test_dec07_features import account,mapped


def test_app_receive_uses_fixed_endpoint_and_exact_target_without_retry():
    api=object.__new__(Share115);calls=[];marker=object()
    api.request=lambda *a,**kw:calls.append((a,kw)) or {'state':True}
    api.receive_app({'share_code':'fixture','receive_code':'abcd'},'123','456',before_send=marker)
    assert calls==[(('POST','/android/2.0/share/receive'),{'before_send':marker,'data':{'share_code':'fixture','receive_code':'abcd','file_id':'123','cid':'456','is_check':0}})]
    with pytest.raises(ValueError):api.receive_app({},'123','https://untrusted.invalid')
    assert len(calls)==1


def test_receive_protocol_is_frozen_per_new_task_not_changed_on_existing_work():
    a,b=account('A'),account('B');first=mapped(a)
    db.save_setting('share-copy:'+str(a['id']),{'state':'ready'})
    db.save_setting('gateway_policy',{'cloud_share_protocol':'app'})
    result=replicas.enqueue(first,b['id'])
    db.save_setting('gateway_policy',{'cloud_share_protocol':'web'})
    repeated=replicas.enqueue(first,b['id']);assert repeated['id']==result['id']
    with db.tx() as c:
        ctx=c.execute('SELECT context FROM replica_tasks WHERE id=%s',(uuid.UUID(result['id']),)).fetchone()['context']
    assert ctx['share_receive_protocol']=='app'
    second=mapped(a,'Another')
    next_task=replicas.enqueue(second,b['id'])
    with db.tx() as c:
        ctx=c.execute('SELECT context FROM replica_tasks WHERE id=%s',(uuid.UUID(next_task['id']),)).fetchone()['context']
    assert ctx['share_receive_protocol']=='web'


def test_uncertain_receive_never_changes_protocol_or_posts_again(monkeypatch):
    a,b=account('A'),account('B')
    task={'id':uuid.uuid4(),'context':{'target_cid':'42','share_receive_intent':int(time.time()),'share_receive_protocol':'app'}}
    class API:
        row=b;addition={'root_folder_id':'0'}
        def request(self,method,path,**kwargs):assert method=='GET' and path=='/files';return {'data':[]}
        def receive(self,*a,**kw):pytest.fail('uncertain web receive must not repeat')
        def receive_app(self,*a,**kw):pytest.fail('uncertain app receive must not repeat')
    monkeypatch.setattr(share_mirrors,'Share115',lambda *a:API())
    monkeypatch.setattr(share_mirrors,'timed',lambda task,phase,fn,*a,**kw:fn(*a,**kw))
    monkeypatch.setattr(share_mirrors,'create',lambda *a:pytest.fail('uncertain receive must only read its destination'))
    with pytest.raises(Deferred):share_mirrors.step(task,{'path':'/A/movie.mkv','size':100,'provider_hash':'a'*40},a,b)
    assert task['context']['share_receive_protocol']=='app'


def test_protocol_policy_rejects_arbitrary_url_and_preserves_legacy_default():
    assert replicas.policy()['cloud_share_protocol']=='web'
    with pytest.raises(ValidationError):replicas.Policy(cloud_share_protocol='https://untrusted.invalid')
