import uuid
from concurrent.futures import ThreadPoolExecutor
import pytest
from psycopg.types.json import Jsonb
from orchestrator import db,pt_accounting
from orchestrator.adapters import Deferred
from test_workflow import isolated

def source(**settings):
    with db.tx() as c:return c.execute("INSERT INTO connectors(id,kind,name,enabled,config) VALUES(%s,'mteam','fixture',true,%s) RETURNING *",(uuid.uuid4(),Jsonb({'download_cost_mode':'budget','metered_daily_gb':1,**settings}))).fetchone()

def test_seedbox_promotion_exclusion_and_unknown_discount_are_conservative():
    row=source(seedbox_accounting=True,download_cost_mode='free_only')
    candidate={'discount':'FREE','size':123}
    assert pt_accounting.estimate(row,candidate)['factor']==1
    assert pt_accounting.blocked_reason(row,candidate)
    normal=source(download_cost_mode='free_only')
    assert not pt_accounting.blocked_reason(normal,candidate)
    assert pt_accounting.blocked_reason(normal,{'size':123})
    assert pt_accounting.blocked_reason(normal,candidate|{'discount_until':1})

def test_linked_rss_and_api_share_atomic_budget():
    row=source()
    rss={'id':uuid.uuid4(),'kind':'rss','config':{'download_site_id':str(row['id'])}}
    def admit(index):
        try:pt_accounting.admit({'id':uuid.uuid4()},rss if index%2 else row,{'discount':'NORMAL'},400*1024**2);return True
        except Deferred:return False
    with ThreadPoolExecutor(max_workers=5) as pool:results=list(pool.map(admit,range(5)))
    assert sum(results)==2
    assert pt_accounting.usage(row['id'])['estimated_bytes']==800*1024**2

def test_reservation_is_idempotent_and_independent_for_changed_site():
    a=source();b=source();job={'id':uuid.uuid4()}
    for _ in range(3):pt_accounting.admit(job,a,{'discount':'NORMAL'},100)
    assert pt_accounting.usage(a['id'])['tasks']==1
    pt_accounting.admit(job,b,{'discount':'NORMAL'},200)
    assert pt_accounting.usage(b['id'])['estimated_bytes']==200
    with db.tx() as c:c.execute("UPDATE pt_download_reservations SET job_key=job_key||':older',created_at=now()-interval '2 days'")
    pt_accounting.admit(job,a,{'discount':'NORMAL'},300)
    assert pt_accounting.usage(a['id'])['estimated_bytes']==300

def test_zero_budget_and_actual_ratio_floor_prevent_admission(monkeypatch):
    row=source(metered_daily_gb=0)
    with pytest.raises(Deferred):pt_accounting.admit({'id':uuid.uuid4()},row,{'discount':'NORMAL'},1)
    row=source(ratio_auto=True,ratio_floor=1.5)
    monkeypatch.setattr(pt_accounting,'refresh',lambda row:{'ratio':1.2,'allow_download':True})
    with pytest.raises(Deferred):pt_accounting.admit({'id':uuid.uuid4()},row,{'discount':'FREE'},1)
    assert pt_accounting.usage(row['id'])['tasks']==0
