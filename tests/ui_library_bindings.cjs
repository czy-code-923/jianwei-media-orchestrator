const {test}=require('node:test');const assert=require('node:assert/strict');
const fs=require('node:fs'),path=require('node:path'),vm=require('node:vm');
test('library binding dialog uses shipped controls and submits only selected mapping',async()=>{
 const root=path.join(__dirname,'../orchestrator/static');
 const helpers=fs.readFileSync(path.join(root,'app.js'),'utf8').split('\n').filter(x=>/^function (field|select|check)\(/.test(x)).join('\n');
 const ctx=vm.createContext({window:{},esc:s=>String(s??'')});vm.runInContext(helpers,ctx);
 vm.runInContext(fs.readFileSync(path.join(root,'operations-ui.js'),'utf8'),ctx);
 let dialog;const calls=[];
 const data={items:[{key:'documentary',name:'纪录片',explicit_library_id:'58'}],emby:[{id:'58',name:'纪录片',type:'',paths:['/media/jianwei/catalog/documentary']}]};
 const h={select:ctx.select,api:async(...args)=>{calls.push(args);return data;},modal:(title,html,save)=>{dialog={html,save};return dialog;}};
 await ctx.window.JWExtra.action('library-bind','documentary',h);
 assert.match(dialog.html,/value="58" selected/);assert.match(dialog.html,/影视混合/);
 await dialog.save(new Map([['library_id','58']]));
 assert.equal(calls[1][0],'libraries/bindings');assert.equal(calls[1][1],'PUT');
 assert.deepEqual(JSON.parse(JSON.stringify(calls[1][2])),{category:'documentary',library_id:'58'});
});
