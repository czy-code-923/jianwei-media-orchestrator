const {test}=require('node:test');
const assert=require('node:assert/strict');
const fs=require('node:fs');
const path=require('node:path');
const vm=require('node:vm');

async function open(policy,action='sync-dispatch'){
 const root=path.join(__dirname,'../orchestrator/static');
 const app=fs.readFileSync(path.join(root,'app.js'),'utf8');
 const helpers=app.split('\n').filter(line=>/^function (field|select|check)\(/.test(line)).join('\n');
 assert.equal(helpers.split('\n').length,3,'Use the actual shipped form controls');
 const ctx=vm.createContext({window:{},esc:s=>String(s??'').replaceAll('&','&amp;').replaceAll('"','&quot;')});
 vm.runInContext(helpers,ctx);
 vm.runInContext(fs.readFileSync(path.join(root,'features.js'),'utf8'),ctx);
 const calls=[];let modal;
 const h={field:ctx.field,select:ctx.select,check:ctx.check,
  api:async(...args)=>{calls.push(args);return action==='subscription-dispatch'?policy:{dispatch_policy:policy};},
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
 assert.equal(calls[1][0],'sync/dispatch');assert.equal(calls[1][1],'PUT');
 const payload=JSON.parse(JSON.stringify(calls[1][2]));
 assert.deepEqual(payload,{mode:'manual',hold_unstarted:false,reconcile_enabled:false,reconcile_seconds:300});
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
 assert.equal(calls[1][2].reconcile_enabled,true);
 assert.equal(calls[1][2].hold_unstarted,false);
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
