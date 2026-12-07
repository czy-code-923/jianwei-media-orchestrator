const {test}=require('node:test'),assert=require('node:assert/strict'),fs=require('node:fs'),vm=require('node:vm'),path=require('node:path');
test('drive QR action retains the configured helpers when invoked from drive card',async()=>{
 const ctx=vm.createContext({window:{},JWSource:{prepare:async()=>{}}});vm.runInContext(fs.readFileSync(path.join(__dirname,'../orchestrator/static/operations-ui.js'),'utf8'),ctx);
 let title='',html='';const H={api:async()=>({items:[{id:'account',name:'115 账号187',config:{root:'/115-187'}}]}),field:()=>'',select:()=>'',esc:String,modal:(t,h)=>{title=t;html=h;}};
 ctx.window.JWExtra.setup(H);await ctx.window.JWExtra.action('add-115-qr','account');
 assert.match(title,/115/);assert.match(html,/显示二维码/);
});
