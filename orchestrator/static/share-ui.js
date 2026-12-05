'use strict';
window.JWShare=(()=>{
 let H,accounts=[],feeds=[],entries=[],sources=[];
 const actions=new Set(['share-new','share-browse','share-dir','share-dir-use','share-hint','share-watch','share-refresh']);
 const esc=v=>H.esc(v),button=(a,id,label,cls='')=>`<button type="button" class="${cls}" data-action="${a}" data-id="${esc(id||'')}">${label}</button>`;
 const names={'115':'115',quark:'夸克',uc:'UC',aliyun:'阿里云盘',baidu:'百度网盘',google:'Google Drive',onedrive:'OneDrive',pikpak:'PikPak'};
 async function render(h){
  H=h;const [f,e,a]=await Promise.all([H.api('feeds?kind=share'),H.api('feeds/entries/list?kind=share'),H.api('shares/accounts')]);
  feeds=f.items;entries=e.items;accounts=a.items;JWFeatures.setFeedData(feeds,entries);
  const progress={pending:'排队识别',transferring:'转存与校验',transferred:'已转存，待入库',importing:'入库中',review:'待补充资料',skipped:'已有等价资源',completed:'已入库'};
  return `<section class="share-intro card"><div><p class="eyebrow">SHARE TO LIBRARY</p><h2>分享链接，一步归库</h2><p class="muted">粘贴链接，选择网盘与保存目录。自动识别作品和季集、转存、刮削并入库；不明确时保留进度，随时补充资料。</p></div><div class="actions">${button('share-new','','粘贴分享链接','primary')}${button('share-refresh','','刷新进度')}</div><ol class="share-steps"><li>01 <span>读取分享</span></li><li>02 <span>自动匹配</span></li><li>03 <span>转存校验</span></li><li>04 <span>刮削入库</span></li></ol><p class="field-help">手动提交可在晚高峰排队执行，仍遵守账号间隔、熔断、容量预算和播放优先。115 原生转存不下载整片到 VPS。</p></section><section class="card share-progress"><div class="section-head"><h2>处理进度</h2><a href="#feeds">RSS 订阅 →</a></div>${H.table(['资源与资料','大小','进度','处理'],entries.map(x=>{const s=x.job_state||x.state;return [`<div class="title-cell"><strong>${esc(x.title)}</strong><span class="sub">${esc(x.feed_name)}${x.identity.media_id?' · '+esc(x.identity.source)+':'+esc(x.identity.media_id):''}${x.identity.season?' · S'+Number(x.identity.season):''}${x.identity.episode?' E'+Number(x.identity.episode):''}</span>${x.error?'<span class="inline-error">'+esc(x.error)+'</span>':''}</div>`,JWFeatures.size(x.size),H.badge(s,progress[s]||({verifying:'校验中',searching:'等待入库',failed:'任务失败',blocked:'等待处理'})[s]||s)+(x.progress?'<small>'+Number(x.progress)+'%</small>':''),x.job_id?`<a href="#jobs">查看关联任务</a>`:button('share-hint',x.feed_id,'补充作品名')+button('feed-entry-run',x.id,'手动指定资料')]}))}${!entries.length?'<div class="empty"><b>还没有分享任务</b>无需配置 RSS，直接粘贴网盘分享链接即可。</div>':''}${H.pager()}</section><section class="card"><h2>分享记录与持续更新</h2><p class="muted">一次转存与持续订阅分开。已有分享记录保留，不重复创建；同一分享包含新文件时可启用持续检查。</p><div class="account-grid">${feeds.map(x=>`<article class="account-card"><div class="section-head"><h3>${esc(x.name)}</h3>${H.badge(x.enabled?'healthy':'paused',x.enabled?'持续订阅':x.config.share_intake?'单次任务 · 不轮询':'持续检查已暂停')}</div><p>${names[x.provider]||esc(x.provider)} · ${esc(accounts.find(a=>a.id===x.config.target_account)?.name||'待选择账号')}</p><dl class="path-list"><dt>网盘保存目录</dt><dd>${esc(x.config.destination_path||x.config.target_path||'按原订阅目录')}</dd></dl><small>最近读取 ${H.fmtDate(x.last_success)}</small>${x.last_error?'<p class="inline-error">'+esc(x.last_error)+'</p>':''}<div class="actions wrap">${button('feed-check',x.id,'检查新文件')}${button('share-hint',x.id,'补充作品名')}${button('share-watch',x.id,x.enabled?'暂停订阅':'持续检查')}${!H.mini?button('feed-delete',x.id,'删除记录'):''}</div></article>`).join('')}</div></section>`;
 }
 function form(){
  const choices=accounts.map(x=>[x.id,x.name+' · '+(names[x.provider]||'网盘')+(x.native_share?' · 云端直存':' · 来源挂载复制')]);
  const first=accounts.find(x=>x.native_share)||accounts[0];
  return H.field('share_url','网盘分享链接（可直接粘贴聊天中的链接）','','password','提取码随链接保存，不在列表回显。')+H.select('share_account','保存到哪个账号',choices,first?.id||'')+H.field('share_path','保存目录',first?first.root.replace(/\/$/,'')+'/Inbox':'','text','默认 Inbox；可浏览选择已有目录。刮削元数据仍保存在 VPS SSD。')+button('share-browse','','浏览网盘目录')+'<div id="share-dirs" class="share-directory" aria-live="polite"></div>'+H.field('share_title','作品名（文件已含剧名可留空）','','text','例如“吞噬星空”；251 4K.mkv 这类简写文件需补充，集数会自动识别。')+`<details><summary>季数与其他网盘来源</summary>${H.field('share_season','季数提示（仅在多季无法区分时填写）','','number')}<p class="field-help">115 使用原生云端转存。其他网盘当前使用已授权的 OpenList 分享来源挂载；不把普通登录账号当作分享挂载，复制可能消耗服务器流量。</p>${H.select('share_source_account','已授权的分享来源挂载',[['','115 原生直存无需来源挂载'],...sources.map(x=>[x.id,x.name+' · '+(x.config.driver||'OpenList')])],'')}${H.field('share_source_path','来源分享目录（非115）')}${H.check('share_allow_copy','允许通过已授权来源挂载复制，已了解可能消耗VPS流量',false)}</details>`+H.check('share_watch','持续检查此分享后续新增文件',false)+H.field('share_interval','持续检查间隔（秒，最低600）',3600,'number')+'<p class="notice">点击提交后进入持久化队列。只在身份唯一、大小校验通过后入库；限流或正在播放时等待，不反复转存、不强行猜测。</p>';
 }
 async function browse(path,page=1){
  const account=document.querySelector('[name=share_account]').value;
  const saved=document.querySelector('[name=share_path]').value,root=accounts.find(x=>x.id===account)?.root;const target=path||(saved&&saved!==root.replace(/\/$/,'')+'/Inbox'?saved:root);
  const pane=document.querySelector('#share-dirs');pane.textContent='正在读取目录，遵守账号请求间隔…';
  try{const d=await H.api('cloud/browse?account='+encodeURIComponent(account)+'&path='+encodeURIComponent(target)+'&page='+page);
   const parent=d.path.slice(0,d.path.lastIndexOf('/'))||d.root;
   pane.innerHTML=`<p><strong>${esc(d.path)}</strong></p><div class="actions">${button('share-dir-use',encodeURIComponent(d.path),'使用当前目录','primary')}${d.path!==d.root?button('share-dir',encodeURIComponent(parent),'上一级'):''}${button('share-dir',encodeURIComponent(d.root),'账号根目录')}</div><div class="share-folder-list">${d.items.filter(x=>x.is_dir).map(x=>button('share-dir',encodeURIComponent(d.path.replace(/\/$/,'')+'/'+x.name),'📁 '+esc(x.name))).join('')||'<p class="muted">本页没有子目录，当前目录已选中。</p>'}</div>${page>1?button('share-dir',encodeURIComponent(d.path)+'|'+(page-1),'上一页'):''}${page*100<d.total?button('share-dir',encodeURIComponent(d.path)+'|'+(page+1),'下一页'):''}<small>确认使用当前目录后才更新保存地址。目录浏览不扫描全部资源。</small>`;
  }catch(e){pane.textContent=e.message;}
 }
 async function action(a,id,h){
  H=h;
  if(a==='share-refresh')return H.load();
  if(a==='share-browse')return browse();
  if(a==='share-dir-use'){document.querySelector('[name=share_path]').value=decodeURIComponent(id);document.querySelector('#share-dirs').textContent='已选择保存目录';return;}
  if(a==='share-dir'){const [path,page]=id.split('|');return browse(decodeURIComponent(path),Number(page||1));}
  if(a==='share-watch'){const x=feeds.find(f=>f.id===id);return H.api('feeds/'+id,'PUT',{name:x.name,enabled:!x.enabled,config:x.config});}
  if(a==='share-hint'){const x=feeds.find(f=>f.id===id);return H.modal('补充作品名 · 自动继续匹配',H.field('title_hint','作品名',x?.config.title_hint||'')+H.field('season_hint','季数（不确定可留空）',x?.config.season_hint??'','number')+'<p class="field-help">重新核对待确认文件，不修改已有任务、已入库媒体或观看记录。</p>',async f=>H.api('shares/'+id+'/resolve','POST',{title_hint:f.get('title_hint'),season_hint:f.get('season_hint')===''?null:Number(f.get('season_hint'))}));}
  if(a==='share-new'){
   accounts=(await H.api('shares/accounts')).items;sources=(await H.api('connectors')).items.filter(x=>x.kind==='openlist'&&x.enabled);if(!accounts.length)throw Error('请先在网盘账号连接并启用可写账号');
   return H.modal('分享链接 · 自动转存入库',form(),async f=>{const result=await H.api('shares','POST',{url:f.get('share_url'),account_id:f.get('share_account'),path:f.get('share_path'),title_hint:f.get('share_title'),season_hint:f.get('share_season')===''?null:Number(f.get('share_season')),watch:f.has('share_watch'),interval_seconds:Number(f.get('share_interval')),source_account:f.get('share_source_account')||null,source_path:f.get('share_source_path')||'',allow_server_copy:f.has('share_allow_copy')});H.toast(result.message);return result;});
  }
 }
 document.addEventListener('change',e=>{if(e.target.name==='share_account'){const x=accounts.find(x=>x.id===e.target.value);const path=document.querySelector('[name=share_path]');if(path)path.value=x.root.replace(/\/$/,'')+'/Inbox';const pane=document.querySelector('#share-dirs');if(pane)pane.textContent='';}});
 setInterval(()=>{if(H&&location.hash==='#shares'&&!document.hidden&&!document.querySelector('#dialog')?.open)H.load().catch(()=>{});},20000);
 return {handles:p=>p==='shares',hasAction:a=>actions.has(a),render,action};
})();
