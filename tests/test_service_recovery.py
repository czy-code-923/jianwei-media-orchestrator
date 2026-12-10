import copy
import datetime
import importlib.util
import json
import tempfile
import unittest
from pathlib import Path

spec=importlib.util.spec_from_file_location('service_recovery',Path(__file__).parents[1]/'scripts/service_recovery.py')
r=importlib.util.module_from_spec(spec);spec.loader.exec_module(r)
NOW=1800000000


def row(service,running=True,health=None,project='emby-cloud'):
    value={'Id':('a' if service=='postgres' else 'b')*64,
           'Config':{'Labels':{'com.docker.compose.service':service,'com.docker.compose.project.working_dir':r.PLANS[project][0]}},
           'State':{'Running':running,'Paused':False,'Restarting':False,'StartedAt':datetime.datetime.fromtimestamp(NOW-900,datetime.timezone.utc).isoformat()},
           'NetworkSettings':{'Networks':{'emby-cloud_default':{'IPAddress':'172.18.0.20'}}}}
    if health:value['State']['Health']={'Status':health}
    return value


class ServiceRecoveryTests(unittest.TestCase):
    def apply(self,rows,state=None,journal=None,now=NOW,probe=lambda url:True):
        calls=[]
        state=r.reconcile('emby-cloud',Path('/srv/emby-cloud'),rows,state or {},journal or {},now,lambda args:calls.append(args),probe)
        return state,calls

    def test_healthy_services_never_restart(self):
        state,calls=self.apply({'postgres':row('postgres',health='healthy'),'backend':row('backend',health='healthy')})
        self.assertEqual(calls,[]);self.assertTrue(all(state['healthy'].values()))

    def test_manually_stopped_service_stays_stopped(self):
        _,calls=self.apply({'emby':row('emby',False)})
        self.assertEqual(calls,[])

    def test_interrupted_maintenance_resumes_exact_previously_running_container(self):
        value=row('emby',False)
        state,calls=self.apply({'emby':value},journal={'containers':{'emby':value['Id']}})
        self.assertEqual(calls,[['docker','start',value['Id']]])
        self.assertEqual(state['events'][0]['action'],'maintenance_resume')

    def test_old_maintenance_receipt_cannot_start_replaced_container(self):
        value=row('emby',False)
        _,calls=self.apply({'emby':value},journal={'containers':{'emby':'c'*64}})
        self.assertEqual(calls,[])

    def test_dependencies_must_recover_before_dependents(self):
        rows={'postgres':row('postgres',health='unhealthy'),'backend':row('backend',False)}
        _,calls=self.apply(rows,journal={'containers':{'backend':rows['backend']['Id']}})
        self.assertEqual(calls,[])

    def test_unhealthy_requires_three_observations_and_one_minute(self):
        rows={'emby':row('emby')};state={}
        for offset in [0,10,20,59]:
            state,calls=self.apply(rows,state,now=NOW+offset,probe=lambda url:False)
            self.assertEqual(calls,[])
        state,calls=self.apply(rows,state,now=NOW+60,probe=lambda url:False)
        self.assertEqual(calls,[['docker','restart','--time','15',rows['emby']['Id']]])

    def test_single_transient_failure_resets(self):
        rows={'emby':row('emby')}
        state,_=self.apply(rows,probe=lambda url:False)
        state,_=self.apply(rows,state,now=NOW+30)
        state,calls=self.apply(rows,state,now=NOW+60,probe=lambda url:False)
        self.assertEqual(calls,[]);self.assertEqual(state['services']['emby']['failures'],1)

    def test_cooldown_and_hourly_cap_prevent_restart_storms(self):
        rows={'emby':row('emby')}
        for starts in [[NOW-599],[NOW-3000,NOW-2000,NOW-1000]]:
            state={'services':{'emby':{'restarts':starts,'failures':9,'first_failure':NOW-100}}}
            _,calls=self.apply(rows,state,probe=lambda url:False)
            self.assertEqual(calls,[])

    def test_starting_paused_and_recent_containers_get_no_intervention(self):
        for field in ['Paused','Restarting','recent']:
            value=row('emby')
            if field=='recent':value['State']['StartedAt']=datetime.datetime.fromtimestamp(NOW-179,datetime.timezone.utc).isoformat()
            else:value['State'][field]=True
            _,calls=self.apply({'emby':value},{'services':{'emby':{'failures':9,'first_failure':NOW-100}}},probe=lambda url:False)
            self.assertEqual(calls,[])

    def test_only_one_intervention_per_tick(self):
        rows={'postgres':row('postgres',False),'emby':row('emby',False)}
        _,calls=self.apply(rows,journal={'containers':{k:v['Id'] for k,v in rows.items()}})
        self.assertEqual(len(calls),1)

    def test_inventory_rejects_other_directory_and_ambiguous_service(self):
        value=row('postgres')
        for values in [[value,value],[value|{'Config':{'Labels':{'com.docker.compose.service':'postgres','com.docker.compose.project.working_dir':'/other'}}}]]:
            def run(args):return 'a' if args[1]=='ps' else json.dumps(values)
            with self.assertRaises(ValueError):r.inventory('emby-cloud',Path('/srv/emby-cloud'),run)

    def test_no_healthcheck_does_not_treat_idle_worker_as_hung(self):
        value=row('worker',project='jianwei-media')
        self.assertTrue(r.healthy('jianwei-media','worker',value,lambda url:False))

    def test_probe_failure_does_not_trigger_cloud_io(self):
        urls=[]
        self.assertFalse(r.healthy('jianwei-media','openlist',row('openlist'),lambda url:urls.append(url) or False))
        self.assertEqual(urls,['http://127.0.0.1:13102/api/public/settings'])

    def test_pid_identity_uses_boot_id_and_start_ticks(self):
        self.assertIsNone(r.process_identity(-1))
        self.assertIsNone(r.process_identity(999999999))


if __name__=='__main__':unittest.main()
