const {test}=require('node:test');
const assert=require('node:assert/strict');
const fs=require('node:fs');
const path=require('node:path');
const vm=require('node:vm');

test('Web and Mini App request execution submit an explicit source choice',async()=>{
 for(const mini of [false,true]){
  const root=path.join(__dirname,'../orchestrator/static');const esc=s=>String(s??'');
  const ctx=vm.createContext({window:{},esc});
  const helpers=fs.readFileSync(path.join(root,'app.js'),'utf8').split('\n').filter(x=>/^function (field|select|check)\(/.test(x)).join('\n');
  vm.runInContext(helpers,ctx);vm.runInContext(fs.readFileSync(path.join(root,'source-ui.js'),'utf8'),ctx);ctx.JWSource=ctx.window.JWSource;
  vm.runInContext(fs.readFileSync(path.join(root,'features.js'),'utf8'),ctx);
  const calls=[];let modal;const sid='00000000-0000-4000-8000-000000000001';
  const H={mini,esc,field:ctx.field,select:ctx.select,check:ctx.check,badge:()=>'',fmtDate:()=>'',head:()=>'',table:()=>'',pager:()=>'',
   api:async(p,...args)=>{calls.push([p,...args]);if(p.startsWith('requests?'))return {items:[{require_key:'request/one',job_id:'job',status:'accepted',task_state:'blocked',awaiting_dispatch:true}]};if(p==='jobs/job')return {title:'测试剧',policy:{source_mode:'auto',site_ids:[]}};if(p==='sources')return {items:[{id:sid,name:'测试PT',settings:{}}]};return {};},
   modal:(title,html,save)=>{modal={title,html,save};return modal;}};
  await ctx.window.JWFeatures.render('requests',H);await ctx.window.JWFeatures.action('request-run','request/one',H);
  assert.match(modal.html,/仅所选来源/);await modal.save(new Map([['source_mode','only'],['site:'+sid,'on']]));
  const last=calls.at(-1);assert.equal(last[0],'requests/request%2Fone/execute');assert.equal(last[1],'POST');assert.equal(last[2].source_mode,'only');assert.deepEqual(Array.from(last[2].site_ids),[sid]);
 }
});

async function open(policy,action='sync-dispatch'){
 const root=path.join(__dirname,'../orchestrator/static');
 const app=fs.readFileSync(path.join(root,'app.js'),'utf8');
 const helpers=app.split('\n').filter(line=>/^function (field|select|check)\(/.test(line)).join('\n');
 assert.equal(helpers.split('\n').length,3,'Use the actual shipped form controls');
 const ctx=vm.createContext({window:{},esc:s=>String(s??'').replaceAll('&','&amp;').replaceAll('"','&quot;')});
 vm.runInContext(helpers,ctx);
 vm.runInContext(fs.readFileSync(path.join(root,'source-ui.js'),'utf8'),ctx);ctx.JWSource=ctx.window.JWSource;
 vm.runInContext(fs.readFileSync(path.join(root,'features.js'),'utf8'),ctx);
 const calls=[];let modal;
 const h={field:ctx.field,select:ctx.select,check:ctx.check,
  api:async(...args)=>{calls.push(args);if(args[0]==='sources')return {items:[{id:'fixture-source',name:'测试PT',settings:{}}]};return action==='subscription-dispatch'?policy:{dispatch_policy:policy};},
  modal:(title,html,save)=>{modal={title,html,save};return modal;}};
 await ctx.window.JWFeatures.action(action,'',h);
 return {modal,calls};
}

test('dispatch dialog uses real form controls and preserves configured values',async()=>{
 const {modal,calls}=await open({mode:'manual',reconcile_enabled:false,reconcile_seconds:300});
 assert.match(modal.html,/name="reconcile_seconds" type="number" value="300"/);
 assert.match(modal.html,/name="reconcile_enabled"/);
 const form=new Map([['mode','manual'],['reconcile_seconds','300']]);
 await modal.save(form);
 assert.equal(calls.at(-1)[0],'sync/dispatch');assert.equal(calls.at(-1)[1],'PUT');
 const payload=JSON.parse(JSON.stringify(calls.at(-1)[2]));
 assert.deepEqual(payload,{mode:'manual',hold_unstarted:false,apply_unstarted:false,release_waiting:false,reconcile_enabled:false,reconcile_seconds:300});
});

test('subscription confirmation default saves independently from request dispatch',async()=>{
 const {modal,calls}=await open({mode:'auto'},'subscription-dispatch');
 assert.match(modal.html,/与求片同步策略独立/);
 assert.match(modal.html,/value="auto" selected/);
 await modal.save(new Map([['mode','manual']]));
 assert.equal(calls[0][0],'subscriptions/dispatch-policy');
 assert.equal(calls[1][0],'subscriptions/dispatch-policy');
 assert.equal(calls[1][2].mode,'manual');
 assert.ok(!calls.some(c=>c[0]==='sync/dispatch'));
});

test('default local reconciliation is visible and can be submitted',async()=>{
 const {modal,calls}=await open({mode:'manual'});
 assert.match(modal.html,/name="reconcile_enabled" checked/);
 assert.match(modal.html,/name="reconcile_seconds" type="number" value="120"/);
 await modal.save(new Map([['mode','manual'],['reconcile_enabled','on'],['reconcile_seconds','120']]));
 assert.equal(calls.at(-1)[2].reconcile_enabled,true);
 assert.equal(calls.at(-1)[2].hold_unstarted,false);
});

test('global request source selection is shown, preserved and submitted separately',async()=>{
 const {modal,calls}=await open({mode:'auto',source_mode:'only',site_ids:['fixture-source']});
 assert.match(modal.html,/value="only" selected/);assert.match(modal.html,/name="site:fixture-source" checked/);
 assert.match(modal.html,/与自动追新默认来源独立/);
 await modal.save(new Map([['mode','auto'],['source_mode','prefer'],['site:fixture-source','on'],['apply_unstarted','on'],['reconcile_seconds','120']]));
 const payload=calls.at(-1)[2];assert.equal(payload.source_mode,'prefer');assert.deepEqual(Array.from(payload.site_ids),['fixture-source']);assert.equal(payload.apply_unstarted,true);
});

test('gateway hot and cold retention controls submit independent numeric deadlines',async()=>{
 const root=path.join(__dirname,'../orchestrator/static');
 const helpers=fs.readFileSync(path.join(root,'app.js'),'utf8').split('\n').filter(x=>/^function (field|select|check)\(/.test(x)).join('\n');
 const ctx=vm.createContext({window:{},esc:s=>String(s??'')});vm.runInContext(helpers,ctx);vm.runInContext(fs.readFileSync(path.join(root,'features.js'),'utf8'),ctx);
 let dialog;const calls=[];
 const policy={redirect_only:true,dynamic_enabled:true,retention_days:3,hot_retention_days:7,cold_retention_days:1,pressure_ratio:.8,target_accounts:[],hot_threshold:2,max_replicas:3,daily_budget_gb:5000,copy_limit_kib:4096};
 const h={field:ctx.field,select:ctx.select,check:ctx.check,esc:s=>String(s??''),head:()=>'',table:()=>'',api:async(...a)=>{calls.push(a);return a[0]==='replicas'?{policy,items:[]}:{leases:[],account_load:[],profiles:[],hot:[],items:[]}},modal:(title,html,save)=>{dialog={html,save}}};
 await ctx.window.JWFeatures.render('gateway',h);await ctx.window.JWFeatures.action('gateway-policy','',h);
 assert.match(dialog.html,/name="hot_retention_days" type="number" value="7"/);assert.match(dialog.html,/name="cold_retention_days" type="number" value="1"/);
 const form=new Map([['hot_retention_days','5'],['cold_retention_days','2'],['pressure_ratio','.8'],['mirror_budget_gb','2000'],['min_free_gb','20'],['hot_threshold','2'],['max_replicas','3'],['daily_budget_gb','5000'],['copy_limit_kib','4096'],['redirect_only','on']]);await dialog.save(form);
 const payload=calls.find(x=>x[0]==='gateway/policy')[2];assert.equal(payload.hot_retention_days,5);assert.equal(payload.cold_retention_days,2);assert.equal(payload.retention_days,3);
});
