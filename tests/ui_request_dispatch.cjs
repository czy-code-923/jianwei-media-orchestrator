const {test}=require('node:test');
const assert=require('node:assert/strict');
const fs=require('node:fs');
const path=require('node:path');
const vm=require('node:vm');

async function open(policy){
 const root=path.join(__dirname,'../orchestrator/static');
 const app=fs.readFileSync(path.join(root,'app.js'),'utf8');
 const helpers=app.split('\n').filter(line=>/^function (field|select|check)\(/.test(line)).join('\n');
 assert.equal(helpers.split('\n').length,3,'Use the actual shipped form controls');
 const ctx=vm.createContext({window:{},esc:s=>String(s??'').replaceAll('&','&amp;').replaceAll('"','&quot;')});
 vm.runInContext(helpers,ctx);
 vm.runInContext(fs.readFileSync(path.join(root,'features.js'),'utf8'),ctx);
 const calls=[];let modal;
 const h={field:ctx.field,select:ctx.select,check:ctx.check,
  api:async(...args)=>{calls.push(args);return {dispatch_policy:policy};},
  modal:(title,html,save)=>{modal={title,html,save};return modal;}};
 await ctx.window.JWFeatures.action('sync-dispatch','',h);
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

test('default local reconciliation is visible and can be submitted',async()=>{
 const {modal,calls}=await open({mode:'manual'});
 assert.match(modal.html,/name="reconcile_enabled" checked/);
 assert.match(modal.html,/name="reconcile_seconds" type="number" value="120"/);
 await modal.save(new Map([['mode','manual'],['reconcile_enabled','on'],['reconcile_seconds','120']]));
 assert.equal(calls[1][2].reconcile_enabled,true);
 assert.equal(calls[1][2].hold_unstarted,false);
});
