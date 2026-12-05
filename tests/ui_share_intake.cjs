const {test}=require('node:test');const assert=require('node:assert/strict');
const fs=require('node:fs'),path=require('node:path'),vm=require('node:vm');
test('share dialog uses actual form controls and queues encrypted server intake',async()=>{
 const root=path.join(__dirname,'../orchestrator/static');
 const helpers=fs.readFileSync(path.join(root,'app.js'),'utf8').split('\n').filter(x=>/^function (field|select|check)\(/.test(x)).join('\n');
 const ctx=vm.createContext({window:{},esc:s=>String(s??''),document:{addEventListener:()=>{}},setInterval:()=>{}});vm.runInContext(helpers,ctx);
 vm.runInContext(fs.readFileSync(path.join(root,'share-ui.js'),'utf8'),ctx);
 let dialog;const calls=[];const account={id:'one',name:'115 主盘',root:'/115-main',provider:'115',native_share:true};
 const h={esc:s=>String(s??''),field:ctx.field,select:ctx.select,check:ctx.check,toast:()=>{},api:async(...a)=>{calls.push(a);return {items:a[0]==='connectors'?[]:[account],message:'queued'};},modal:(t,html,save)=>{dialog={html,save};}};
 await ctx.window.JWShare.action('share-new','',h);
 assert.match(dialog.html,/value="one" selected/);assert.match(dialog.html,/\/115-main\/Inbox/);assert.match(dialog.html,/作品名/);assert.doesNotMatch(dialog.html,/type="checkbox"[^>]*share_watch[^>]*checked/);
 await dialog.save(new Map([['share_url','https://115cdn.com/s/fixture123'],['share_account','one'],['share_path','/115-main/Inbox'],['share_title','吞噬星空'],['share_season',''],['share_interval','3600']]));
 const sent=calls.find(x=>x[0]==='shares');assert.equal(sent[1],'POST');assert.equal(sent[2].account_id,'one');assert.equal(sent[2].title_hint,'吞噬星空');assert.equal(sent[2].season_hint,null);assert.equal(sent[2].watch,false);
});
test('RSS and cloud share list queries stay isolated through real pager helper',()=>{
 const file=path.join(__dirname,'../orchestrator/static/list-ui.js');const ctx=vm.createContext({window:{},URL,document:{addEventListener:()=>{}}});vm.runInContext(fs.readFileSync(file,'utf8'),ctx);
 const list=ctx.window.JWList;
 assert.match(list.params('feeds/entries/list','shares',2),/kind=share/);assert.match(list.params('feeds/entries/list','feeds',1),/kind=rss/);
 assert.equal(list.params('feeds?kind=share','shares',2),'feeds?kind=share');
});
