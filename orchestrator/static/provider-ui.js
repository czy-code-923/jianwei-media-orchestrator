'use strict';
window.JWProviders=(()=>{
 let H,rows=[];
 const labels={unverified:'尚未验证',queued:'验证排队中',ready:'已验证，可优先分享转存',needs_confirmation:'需本人确认首次分享协议',failed:'验证未通过'};
 async function edit(id){
  const r=rows.find(x=>x.id===id),c=r?.config||{};
  const quota=id?await H.api('connectors/'+id+'/dian-budget'):null;
  const usage=quota?'<p class="notice">今日已确认 '+quota.completed+' 份 · 待确认 '+quota.pending+' 份 · 已用及预留积分 '+quota.points+' / '+quota.daily_points+'。份数和积分分别限制，按北京时间零点换日。</p>':'';
  return H.modal('癫影 · 网页自动采集',usage+H.field('name','连接名称',r?.name||'癫影网页')+H.field('cookie_value','登录Cookie或Cookie JSON（留空保留）','','password')+H.select('target_account','默认115存储账号（任务指定主盘优先）',rows.filter(x=>x.kind==='openlist'&&x.enabled&&x.config.driver==='115 Cloud').map(x=>[x.id,x.name]),c.target_account||'')+H.field('poll_seconds','自动查询缓存间隔（秒，至少900）',c.poll_seconds||1800,'number')+H.check('enabled','启用网页登录连接',r?.enabled??true)+H.check('auto_signin','每天一次普通签到（不使用幸运签到）',c.auto_signin||false)+H.check('allow_unlock','允许按下面预算自动解锁；关闭时只读取已解锁分享',c.allow_unlock||false)+H.field('max_unlock_points','每份分享最多消耗积分',c.max_unlock_points||0,'number')+H.field('daily_points','每日积分预算',c.daily_points??20,'number')+H.field('daily_unlocks','每日最多新解锁份数（1–1000）',c.daily_unlocks||5,'number')+'<p class="field-help">使用公开TMDB作品路由和正常网页筛选，不模拟未授权OpenAPI。季集、画质、容量继续核验，之后交给分享转存、SSD刮削和增量入库。授权失效或验证码会停止等待人工处理。Cookie仅加密保存。</p>',async f=>{
   const raw=String(f.get('cookie_value')||'').trim();const credentials=raw?(raw.startsWith('[')?{cookies_json:raw}:{cookie:raw}):undefined;
   return H.api('connectors/'+(id||crypto.randomUUID()),'PUT',{kind:'dianying',name:f.get('name'),enabled:f.has('enabled'),credentials,config:{...c,url:'https://m.dian115.com',concurrency:1,interval_seconds:30,poll_seconds:Number(f.get('poll_seconds')),auto_signin:f.has('auto_signin'),allow_unlock:f.has('allow_unlock'),max_unlock_points:Number(f.get('max_unlock_points')),daily_points:Number(f.get('daily_points')),daily_unlocks:Number(f.get('daily_unlocks')),target_account:f.get('target_account')}})
  });
 }
 async function probe(id){
  const s=await H.api('connectors/'+id+'/share-copy');
  return H.modal('115分享复制 · 创建与撤销验证',`<p class="notice">${H.esc(labels[s.state]||s.state)}${s.error?' · '+H.esc(s.error):''}</p><ol class="field-help"><li>在115手机App确认登录的是当前所选账号（例如账号187）。</li><li>选择你有权分享的小视频，点击分享并新建链接，阅读后由本人同意首次分享协议；已有旧分享不算本次新建验证。</li><li>回到这里，选择本账号的小体积文件，勾选确认后保存。后台自动创建并立即撤销测试分享，完成后显示已验证。</li></ol><p class="field-help">这是首次分享协议，与扫码登录是两件事；目录和播放已正常的账号不需要重新扫码。</p><p><a href="${s.agreement_url}" target="_blank" rel="noopener noreferrer">前往115确认首次分享协议 ↗</a> · <a href="${s.protocol_url}" target="_blank" rel="noopener noreferrer">阅读分享协议</a></p>`+H.select('resource_id','选择你有权分享的小体积验证文件',s.probe_files.map(x=>[x.id,x.path+' · '+(x.size/1024**2).toFixed(1)+' MiB']))+H.check('confirm_share','确认验证文件为自有或有分享许可；将创建短期分享并立即撤销',false)+'<p class="field-help">只验证分享能力，不修改主资源。授权通过后，自动与手动复制均优先使用限定接收方的短期分享；未验证分享能力才退回散列秒传。分享完成后撤销。复制从不阻塞主盘已有空闲槽位的起播，已建立的CDN传输不能由服务端中途换网盘。</p>',async f=>H.api('connectors/'+id+'/share-copy','POST',{resource_id:f.get('resource_id'),confirm_share:f.has('confirm_share')}));
 }
 async function mount(page,helpers){
  H=helpers;if(!['sites','drives','gateway'].includes(page))return;
  if(page==='gateway'){const coverage=await H.api('replicas/coverage');const summary=document.createElement('div');summary.className='card';const pool=coverage.pool||{};summary.innerHTML='<h3>热门资源轮换池</h3><p><b>'+(pool.ready||0)+' / '+(pool.selected||0)+'</b> 个入选版本已具备健康备用盘 · 最多 '+(pool.limit||20)+' 个版本</p><p>托管副本 '+(pool.owned_copies||0)+' 份 · '+(Number(pool.owned_bytes||0)/1024**3).toFixed(2)+' GiB / '+(pool.budget_gb||500)+' GiB</p><p class="muted">'+H.esc(pool.note||'按真实观看热度准备，不复制全库。')+'</p><p class="field-help">'+(pool.selected?'热池按近期 '+pool.window_days+' 天的真实播放回传排序。':'尚无近期真实观看记录，不随机复制全库。')+'分享转存仍占目标盘容量；主盘有空位直接起播，复制不进入起播等待路径。已建立的外部视频传输不能中途强制切盘。</p>';document.querySelector('#content').append(summary);
   const d=await H.api('cloud/copy-capabilities');const names=Object.fromEntries(d.accounts.map(a=>[a.id,a.name]));const card=document.createElement('div');card.className='card';card.innerHTML='<h3>跨账号复制能力与实际验证</h3><p class="muted">'+H.esc(d.note)+'</p>'+H.table(['来源 → 目标','方法 / 当前状态','此方向实测'],d.items.filter(v=>v.source!==v.target).map(v=>[H.esc(names[v.source]+' → '+names[v.target]),H.esc(v.label),v.verified?'已通过 · '+H.esc(v.verified_method)+' · '+H.fmtDate(v.verified_at):'尚未实测']));document.querySelector('#content').append(card);return;
  }
  rows=(await H.api('connectors')).items;
  if(page==='sites'){
   const card=document.createElement('div');card.className='card';card.innerHTML='<div class="panel-head"><div><h3>癫影网页采集</h3><p class="muted">作品定位 → 季集画质筛选 → 有界解锁 → 网盘转存 → 统一入库</p></div><button type="button" data-provider="dian-add">接入癫影网页</button></div>';document.querySelector('#content').prepend(card);
  }else{
   const accounts=rows.filter(x=>x.kind==='openlist'&&x.config.driver==='115 Cloud'&&!x.config.deleted);
   if(!accounts.length)return;
   const values=await Promise.all(accounts.map(async r=>({r,s:await H.api('connectors/'+r.id+'/share-copy')})));
   const card=document.createElement('div');card.className='card';card.innerHTML='<h3>115分享复制验证</h3><p class="muted">播放优先，复制在后台独立执行；首次分享协议在115本人确认，返回此处验证。</p>'+values.map(({r,s})=>`<div class="setting-row"><div><b>${H.esc(r.name)}</b><p>${H.esc(labels[s.state]||s.state)}</p></div><button type="button" data-provider="share-probe" data-id="${r.id}">验证 / 查看结果</button></div>`).join('');document.querySelector('#content').append(card);
  }
 }
 document.addEventListener('click',async e=>{const b=e.target.closest('[data-provider]');if(!b)return;b.disabled=true;try{if(b.dataset.provider==='dian-add')await edit();else await probe(b.dataset.id)}catch(error){H.toast(error.message)}finally{b.disabled=false}});
 return {mount,edit:(id,helpers)=>{H=helpers;return edit(id)}};
})();
