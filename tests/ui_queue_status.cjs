const {test}=require('node:test');
const assert=require('node:assert/strict');
const fs=require('node:fs'),path=require('node:path'),vm=require('node:vm');

test('queue status separates saved caps from worker admission and refreshes without page rebuild',async()=>{
 const timers=[],cards=[];let calls=0,loads=0;
 const values={workflow_concurrency:4,recognition_concurrency:2,transfer_concurrency:2};
 const status={textContent:''};
 const document={addEventListener(){},createElement(){return {isConnected:true,querySelector(){return status;}}},
  querySelector(selector){assert.equal(selector,'#content');return {prepend(card){cards.push(card);}}}};
 const ctx=vm.createContext({window:{},document,setTimeout:fn=>{timers.push(fn);return timers.length},clearTimeout(){}});
 vm.runInContext(fs.readFileSync(path.join(__dirname,'../orchestrator/static/automation-ui.js'),'utf8'),ctx);
 const h={esc:value=>String(value??'').replaceAll('&','&amp;').replaceAll('<','&lt;'),load(){loads++},
  async api(){calls++;return {settings:{...values,scan_seconds:21600,max_downloads:1},queue:{configured:values,
   effective:calls===1?{workflow_concurrency:1,recognition_concurrency:1,transfer_concurrency:1}:values,
   reasons:calls===1?['主机CPU或磁盘IO繁忙']:[],activity:{running:values}},alerts:[]}}};
 await ctx.window.JWAutomation.mount('overview',h);
 assert.match(cards[0].innerHTML,/设定 任务 4 \/ 识别 2 \/ 转存 2/);
 assert.match(cards[0].innerHTML,/实际准入 任务 1 \/ 识别 1 \/ 转存 1/);
 assert.match(cards[0].innerHTML,/降档：主机CPU或磁盘IO繁忙/);
 await timers[0]();
 assert.match(status.textContent,/实际准入 任务 4 \/ 识别 2 \/ 转存 2/);
 assert.match(status.textContent,/正常运行/);
 assert.equal(cards.length,1);assert.equal(loads,0);
 cards[0].isConnected=false;await timers[1]();assert.equal(calls,2);
});
