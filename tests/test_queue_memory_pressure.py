from orchestrator import queue_capacity,db

def memory(tmp_path,monkeypatch,current=768,reclaim=280,slab=40,stall=0):
    for name,value in {'memory.max':str(768*1048576),'memory.current':str(current*1048576),
                       'memory.stat':f'anon {400*1048576}\ninactive_file {reclaim*1048576}\nslab_reclaimable {slab*1048576}\n',
                       'memory.pressure':f'full avg10={stall} avg60=0.00 avg300=0.00 total=0\n'}.items():
        (tmp_path/name).write_text(value)
    monkeypatch.setattr(queue_capacity,'CGROUP',tmp_path)
    monkeypatch.setattr(queue_capacity,'host',lambda:{'memory_available_mib':9000})
    monkeypatch.setattr(queue_capacity.background_budget,'busy',lambda:False)

def test_full_cgroup_with_reclaimable_cache_keeps_saved_lanes(tmp_path,monkeypatch):
    memory(tmp_path,monkeypatch)
    result=queue_capacity.decision(queue_capacity.PRESETS['fast'])
    assert result['effective']==queue_capacity.configured(queue_capacity.PRESETS['fast'])
    assert result['reasons']==[]
    assert result['worker_memory']['working_set_bytes']==448*1048576

def test_real_unreclaimable_memory_pressure_limits_new_admissions(tmp_path,monkeypatch):
    memory(tmp_path,monkeypatch,reclaim=20,slab=0)
    result=queue_capacity.decision(queue_capacity.PRESETS['fast'])
    assert set(result['effective'].values())=={1}
    assert any('85%' in x for x in result['reasons'])

def test_memory_stalls_are_not_hidden_by_cached_pages(tmp_path,monkeypatch):
    memory(tmp_path,monkeypatch,stall=3)
    assert set(queue_capacity.limits(queue_capacity.PRESETS['fast']).values())=={1}

def test_telemetry_failure_is_not_an_invented_memory_pressure(tmp_path,monkeypatch):
    memory(tmp_path,monkeypatch)
    (tmp_path/'memory.stat').unlink()
    assert queue_capacity.worker_memory()=={'stall_avg10':0.0}
    assert queue_capacity.limits(queue_capacity.PRESETS['fast'])['workflow_concurrency']==4

def test_api_does_not_use_own_cgroup_for_worker_snapshot(monkeypatch):
    monkeypatch.setattr(queue_capacity,'host',lambda:{'cpu_threads':4,'memory_available_mib':9000})
    monkeypatch.setattr(queue_capacity,'decision',lambda cfg:(_ for _ in ()).throw(AssertionError('API cgroup is not worker telemetry')))
    monkeypatch.setattr(db,'setting',lambda *a:{'at':0,'effective':{'workflow_concurrency':4}})
    result=queue_capacity.snapshot(queue_capacity.PRESETS['fast'])
    assert result['stale'] and result['effective']['workflow_concurrency']==4
