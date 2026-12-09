"""Recover only owners proven absent by the local Docker/process inventory."""
import json,pathlib,re

TABLES=('jobs','replica_tasks','resource_automation','feed_entries','subscriptions','feeds')
LINK_OWNER="(split_part(owner,':',1)||':'||split_part(owner,':',2))"
def live_owners(containers,read_stat):
    live=set()
    for row in containers:
        if not row['State']['Running']:continue
        host=row['Config']['Hostname']
        # Reading /proc can race a restart; caller must retry the whole pass.
        value=read_stat(int(row['State']['Pid'])).rsplit(')',1)[1].split()[19]
        live.add(host+':'+value)
    return live

def recover(run,dc,drained=False):
    query="SELECT EXISTS(SELECT 1 FROM information_schema.columns WHERE table_name='account_leases' AND column_name='owner_instance')"
    owned=dc('exec','-T','database','psql','-U','jianwei','-d','jianwei','-Atc',query).strip()==b't'
    if not owned and not drained:return {'recovered':0}
    tables=['account_leases','account_waiters','account_task_waiters',*TABLES]
    if drained:
        predicate='true'
    else:
        union=' UNION '.join('SELECT owner_instance FROM '+t+' WHERE '+('expires_at>now()' if t in tables[:3] else 'lease_until IS NOT NULL') for t in tables)
        union+=" UNION SELECT "+LINK_OWNER+" AS owner_instance FROM operation_leases WHERE key LIKE 'link:%' AND owner ~ '^[0-9a-f]{12,64}:[0-9]{1,20}:[0-9a-f-]{36}$'"
        raw=dc('exec','-T','database','psql','-U','jianwei','-d','jianwei','-Atc','SELECT coalesce(json_agg(owner_instance),\'[]\') FROM ('+union+') s WHERE owner_instance IS NOT NULL')
        owners=json.loads(raw)
        if not any(owners):return {'recovered':0}
    # Query candidate owners BEFORE inventory so a newly-created container
    # cannot be mistaken for an absent owner from an older inventory.
    ids=run(['docker','ps','-aq']).decode().split()
    values=json.loads(run(['docker','inspect',*ids])) if ids else []
    live=live_owners(values,lambda pid:(pathlib.Path('/proc')/str(pid)/'stat').read_text())
    if drained:
        active=[v for v in values if v['State']['Running'] and v['Config'].get('Labels',{}).get('com.docker.compose.project')=='jianwei-media' and v['Config']['Labels'].get('com.docker.compose.service') in ('api','worker','scheduler')]
        if active:raise ValueError('Cannot recover leases while an application owner is running')
    else:
        dead=sorted({x for x in owners if isinstance(x,str) and re.fullmatch(r'[0-9a-f]{12,64}:\d{1,20}',x) and x not in live})
        if not dead:return {'recovered':0}
        # Strict syntax above is the sole source of these SQL literals.
        predicate='owner_instance IN ('+','.join("'"+x+"'" for x in dead)+')'
    link_predicate='true' if drained else LINK_OWNER+' IN ('+','.join("'"+x+"'" for x in dead)+')'
    statements=["DELETE FROM operation_leases WHERE key LIKE 'link:%' AND "+link_predicate]
    for t in tables[:3]:statements.append('DELETE FROM '+t+' WHERE '+predicate)
    for t in TABLES:
        statements.append('UPDATE '+t+' SET lease_until=NULL'+(',lease_owner=NULL' if t=='jobs' else '')+' WHERE lease_until IS NOT NULL AND '+predicate)
    sql='BEGIN;'+ ';'.join(statements)+';COMMIT;'
    result=dc('exec','-T','database','psql','-v','ON_ERROR_STOP=1','-U','jianwei','-d','jianwei','-Atc',sql).decode()
    count=sum(int(x.split()[-1]) for x in result.splitlines() if x.startswith(('DELETE ','UPDATE ')))
    return {'recovered':count,'all_application_owners_stopped':drained}
