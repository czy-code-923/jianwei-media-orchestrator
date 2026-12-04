'use strict';
window.JWExtra=(()=>{
 let H,downloads=[],accounts=[],resources=[],jobs=[],library=[],filter='pending',category='',trash=false;
 const pages=new Set(['resources','downloaders','libraries']);
 const actions=new Set(['library-covers','library-order','resource-delete','library-sync','resource-filter','resource-selected','resource-all','resource-scan','resource-location','resource-relocate','job-attention','library-provision','torrent-stop','torrent-start','torrent-delete','torrent-delete-all','torrent-policy','torrent-cleanup','source-cleanup-retry','pt-settings','connector-delete','feed-delete','certificate-delete','add-115-qr','cloud-qr-start','cloud-qr-check','notification-bot','notification-example','provider-auth','provider-start','provider-status']);
 let qrSession='',qrReady=false,qrTimer;
 const btn=(a,id,text,cls='')=>`<button class="${cls}" data-action="${a}" data-id="${H.esc(id||'')}">${text}</button>`;
 const size=v=>JWFeatures.size(v);
 function storageFields(policy={},rows=accounts){
  policy=JWSource.policy(policy);
  const available=rows.filter(x=>x.kind==='openlist'&&x.enabled),primary=policy.primary_account||policy.account_ids?.[0]||'';
  return JWSource.fields(policy)+`<details class="storage-picker" open><summary>主盘与限时副本</summary>${H.select('primary_account','主盘（原始资源长期保留）',[['','沿用默认存储策略'],...available.map(x=>[x.id,x.name])],primary)}<div class="replica-account-grid">${available.map(x=>{const copy=policy.secondary_accounts?.find(v=>v.account_id===x.id);return `<div class="replica-setting">${H.check('secondary:'+x.id,x.name+' · 作为副盘',!!copy)}${H.field('retention:'+x.id,'保存天数（0 为永久）',copy?.retention_days??3,'number')}</div>`}).join('')}</div><p class="field-help">主盘不能同时选为副盘。每一集副本验证后独立计时，到期退出新播放分配，观看结束且宽限后删除。修改订阅仅影响后续新任务，旧副本期限保留；主盘不删除。</p></details>`;
 }
 function storageData(form,previous={}){
  const primary=form.get('primary_account')||previous.primary_account||previous.account_ids?.[0];
  return {...JWSource.data(form,previous),...(primary?{primary_account:primary,account_ids:[primary]}:{}),secondary_accounts:accounts.filter(x=>form.has('secondary:'+x.id)).map(x=>({account_id:x.id,retention_days:Number(form.get('retention:'+x.id))}))};
 }
 async function prepare(){await JWSource.prepare(H);accounts=(await H.api('connectors')).items;return accounts}
 async function render(page,helpers){H=helpers;
  if(page==='libraries'){
   const data=await H.api('libraries');library=data.items;
   return `<div class="card">${H.head('Emby 分类与入库目录','补齐分类媒体库','library-provision')}<div class="actions">${btn('library-order','','按国内到国外排序')}${btn('library-sync','','同步网盘分类文件夹')}${btn('library-covers','','更新分类封面')}</div><p class="muted">新资源按资料地区、类型或手动分类进入对应库。已有影片保持原位置，分类库的观看权限仍在用户管理系统配置。</p><div class="library-grid">${data.items.map(x=>{const linked=data.emby.find(v=>v.paths.includes(x.emby_path));return `<article class="library-card"><div class="section-head"><h3>${H.esc(x.name)}</h3>${H.badge(linked?'healthy':'blocked',linked?'已关联':'待建立')}</div><small>${H.esc(x.type)}</small><dl class="path-list"><dt>SSD 整理目录</dt><dd>${H.esc(x.local_path)}</dd><dt>Emby 映射</dt><dd>${H.esc(x.emby_path)}</dd></dl></article>`}).join('')}</div></div>`;
  }
  if(page==='downloaders'){
   const [data,conn]=await Promise.all([H.api('downloads'),H.api('connectors')]);accounts=conn.items;downloads=data.items;
   return `<div class="card">${H.head('下载与保种','保种与保留源开关','seeding')}<div class="connection-banner">${H.badge(data.seed_enabled?'healthy':'paused',data.seed_enabled?'新完成任务保种开启':'自动保种关闭')}${H.badge(data.retain_source?'healthy':'paused',data.retain_source?'保留本地保种源':'校验后允许清理源')}<span>单种子策略优先；空闲槽位可用于后台，播放请求优先。</span></div><p class="muted">只管理本系统种子。先下后传且保种/保留源均关闭，主盘和入库核验后自动删种并清理本地源。手动删种留文件会明确保留文件。全删只影响本地种子与源；网盘、海报、NFO和映射保留。请按PT站规则决定保种。</p>${btn('pt-settings','','应用 PT 连接安全设置')}<div class="download-list">${data.items.map(x=>`<article class="download-row"><div><h3>${H.esc(x.name)}</h3><small>${H.esc(x.state)} · ${size(x.size)} · 分享率 ${Number(x.ratio||0).toFixed(2)} · 保种 ${(Number(x.seeding_time||0)/3600).toFixed(1)} 小时</small><progress max="1" value="${Number(x.progress||0)}"></progress><small>下载 ${Number(x.dlspeed)>0?size(x.dlspeed)+'/s':'0 B/s'} · 上传 ${Number(x.upspeed)>0?size(x.upspeed)+'/s':'0 B/s'}</small>${x.source_policy?'<small class="download-source-policy">保种 '+(x.source_policy.seed_enabled?'开启':'关闭')+' · 本地源 '+(x.source_policy.retain_source?'保留':'核验后清理')+'</small>':''}</div><div class="actions wrap">${x.owned?btn('torrent-stop',x.connector_id+'/'+x.hash,'暂停')+btn('torrent-start',x.connector_id+'/'+x.hash,'开始')+(x.job_id?btn('torrent-policy',x.connector_id+'/'+x.hash,'单种子策略'):'')+btn('torrent-delete',x.connector_id+'/'+x.hash,'删种 · 留文件')+btn('torrent-delete-all',x.connector_id+'/'+x.hash,'全删本地')+btn('torrent-cleanup',x.connector_id+'/'+x.hash,'核验并清理'):'其他任务 · 只读'}</div></article>`).join('')||'<p class="muted">当前没有下载或保种任务</p>'}</div></div><div class="card"><h2>本地源处理记录</h2>${H.table(['种子','操作','状态','说明','操作'],(data.cleanups||[]).map(x=>[H.esc(x.name),({auto:'先下后传核验清理',all:'全删本地',keep:'删种留文件'})[x.mode],H.badge(x.state,({queued:'待处理',detached:'已删种 · 清理中',completed:'已完成',failed:'已保留 · 需处理'})[x.state]),H.esc(x.error||'按持久化凭证执行；网盘与元数据保留'),x.state==='failed'?btn('source-cleanup-retry',x.id,'重试原清理'):'' ]))}</div><div class="card"><h2>下载器连接</h2>${conn.items.filter(x=>x.kind==='qbittorrent').map(x=>`<div class="setting-row"><b>${H.esc(x.name)}</b><div>${btn('edit-connector',x.id,'配置')}${btn('test',x.id,'测试')}${btn('connector-delete',x.id,'删除连接')}</div></div>`).join('')}</div>`;
  }
  if(page==='resources'){
   const [data,conn,defs]=await Promise.all([H.api('resources?page='+H.pageNo+'&status='+filter+'&category='+category),H.api('connectors'),H.api('libraries')]);resources=data.items;accounts=conn.items;library=defs.items;JWFeatures.setResources(resources,accounts);const removals=H.mini?{items:[]} : await H.api('resources/deletions/list');const removalHtml=removals.items.length?`<div class="card"><h2>永久删除处理结果</h2>${H.table(['处理编号','状态','说明'],removals.items.map(x=>[H.esc(x.id.slice(0,8)),H.badge(x.state,x.state==='completed'?'已全部处理':x.state==='failed'?'需人工处理':'正在处理 / 等待播放结束'),H.esc(x.error||'文件、映射与独占资料按队列处理')]))}</div>`:'';
   return `<div class="card">${H.head('资源归类与入库','导入本地文件','import-local')}<div class="section-tools resource-filters">${H.select('resource-status','处理状态',[['pending','待刮削入库'],['unmatched','身份待确认'],['imported','已入库'],['all','全部资源']],filter)}${H.select('resource-category','媒体分类',[['','全部分类'],...library.map(x=>[x.key,x.name])],category)}${btn('resource-filter','','筛选')}${btn('resource-scan','','增量扫描')}</div><div class="resource-summary"><span>当前筛选 ${data.total||data.items.length} 项</span><div class="actions">${btn('resource-selected','','处理所选')}${btn('resource-all','','一键处理全部已确认资源','primary')}</div></div><p class="muted">未确认身份的文件先指定资料；已入库资源自动跳过。点击“地址与详情”查看网盘、SSD、STRM / NFO 与副本有效期。</p><div class="resource-cards">${data.items.map(x=>`<article class="resource-row"><div class="resource-main"><label class="resource-select"><input type="checkbox" data-resource-select="${x.id}" ${!x.identity.media_id||x.emby_item_id?'disabled':''}><strong>${H.esc(x.path.split('/').pop())}</strong></label><div class="resource-meta">${H.badge(x.emby_item_id?'healthy':x.identity.media_id?'blocked':'paused',x.emby_item_id?'已入库':x.identity.media_id?'待刮削入库':'身份待确认')}<span>${size(x.size)}</span><span>${H.esc(x.account||'本地')}</span><span>${H.esc(library.find(v=>v.key===(x.identity.category||x.labels.category))?.name||'待分类')}</span>${x.expires_at?'<span>副本至 '+H.fmtDate(x.expires_at)+'</span>':''}</div><small>${x.identity.media_id?H.esc(x.identity.source)+':'+H.esc(x.identity.media_id):'尚未确认影视身份'} ${x.identity.season?'S'+x.identity.season:''}${x.identity.episode?' E'+x.identity.episode:''}</small></div><div class="actions wrap">${btn('resource-location',x.id,'地址与详情')+(!H.mini&&x.connector_id?btn('resource-relocate',x.id,'修复网盘路径'):'')}${btn('resource-match',x.id,'指定资料')}${!H.mini?btn('resource-delete',x.id,'永久删除'):''}${btn(x.emby_item_id?'resource-rescrape':'resource-organize',x.id,x.emby_item_id?'重刮资料':'刮削入库')}${x.emby_item_id&&!H.mini?btn('metadata-history',x.id,'历史资料')+btn('resource-replicate',x.id,'添加副本'):''}</div></article>`).join('')||'<div class="empty"><b>当前分类没有待处理资源</b>可切换到全部资源或执行增量扫描。</div>'}</div>${H.pager()}</div>${removalHtml}`;
  }
 }
 async function action(a,id,helpers){H=helpers;
  if(a==='library-covers')return H.modal('更新全部媒体库分类封面','<p>使用见微统一的彩色精选影视海报拼版与中文分类排版，独立于当前资源。覆盖分类媒体库的总览图片；影片、剧集和单集海报分别保留。</p>',async()=>H.api('libraries/covers','POST',{}));
  if(a==='library-order')return H.api('libraries/order','POST',{});
  if(a==='library-sync')return H.api('libraries/sync','POST',{});
  if(a==='resource-delete'){
   const row=resources.find(x=>x.id===id),name=row.path.split('/').pop();
   return H.modal('永久删除资源及其资料',`<div class="notice">删除实际资源文件、同版本副本、映射、STRM、NFO、独占海报与缓存、关联处理记录和下载源。正在观看时等待结束；同剧其他集仍共用的资料保留。此操作不可撤销。</div><p>${H.esc(name)}</p>`+H.field('confirm_name','输入完整文件名确认','')+H.check('all_copies','同时删除该媒体同版本的所有网盘副本',true),async f=>{const result=await H.api('resources/'+id+'/delete','POST',{confirm_name:f.get('confirm_name'),all_copies:f.has('all_copies')});H.toast(result.message)});
  }

  if(a==='provider-auth'){
   qrReady=false;qrSession='';if(qrTimer)clearInterval(qrTimer);
   const provider=id,labels={google:'Google Drive',onedrive:'OneDrive',aliyun:'阿里云盘 Open'};
   const name=document.querySelector('[name=name]')?.value||labels[provider],mount=document.querySelector('[name=mount_path]')?.value||'/'+provider+'-'+Date.now().toString(36);
   const callback='http://127.0.0.1:13100/api/cloud/oauth/callback';
   return H.modal('自动授权 · '+labels[provider],H.field('provider','网盘类型',provider)+H.field('auth_name','账号名称',name)+H.field('auth_mount','独立挂载目录',mount)+(provider==='aliyun'?H.check('online_app','使用 OpenList 公共授权应用，授权令牌由其在线服务兑换',false):H.field('auth_client_id','自己的应用 Client ID','')+H.field('auth_client_secret','Client Secret（公共客户端可留空）','','password')+`<p class="field-help">Google 可使用已登记下列回调的 Web 应用；OneDrive 同样需允许本机回调。授权返回独立私有端口 13100，避免用户后台会话过期阻断；请先确认该端口已通过本机映射可达：</p><code>${H.esc(callback)}</code>`)+`<p class="field-help">完成官方授权后自动加密保存、创建挂载并验证目录。高级驱动仍可填写已有令牌；只支持代理的驱动不自动启用 302。</p>${btn('provider-start',provider,'开始官方授权','primary')}<div id="provider-auth-result"></div>`,async()=>{if(!qrReady)throw Error('授权或目录验证尚未完成，请先完成授权')});
  }
  if(a==='provider-start'){
   const provider=document.querySelector('[name=provider]').value;
   const result=await H.api('cloud/oauth/start','POST',{provider,name:document.querySelector('[name=auth_name]').value,mount_path:document.querySelector('[name=auth_mount]').value,client_id:document.querySelector('[name=auth_client_id]')?.value||'',client_secret:document.querySelector('[name=auth_client_secret]')?.value||'',online_app:!!document.querySelector('[name=online_app]')?.checked,callback_uri:'http://127.0.0.1:13100/api/cloud/oauth/callback'});
   qrSession=result.id;
   document.querySelector('#provider-auth-result').innerHTML=(result.image?`<img src="${H.esc(result.image)}" width="220" height="220" alt="阿里云盘官方授权二维码">`:`<a class="button primary" href="${H.esc(result.authorize_url)}" target="_blank" rel="noopener noreferrer">打开官方授权页 ↗</a>`)+`<p id="provider-stage" role="status">${H.esc(result.message)}</p>${btn('provider-status','','刷新授权状态')}`;
   if(qrTimer)clearInterval(qrTimer);qrTimer=setInterval(()=>{if(!document.querySelector('#dialog').open){clearInterval(qrTimer);return}action('provider-status','',H).catch(e=>{document.querySelector('#provider-stage').textContent=e.message;clearInterval(qrTimer)})},5000);return;
  }
  if(a==='provider-status'){
   const result=await H.api('cloud/oauth/'+qrSession,'POST',{});document.querySelector('#provider-stage').textContent=result.message||result.state;qrReady=result.state==='ready';if(['ready','authorization_required','failed','expired'].includes(result.state))clearInterval(qrTimer);return;
  }
  if(a==='add-115-qr'){
   qrSession='';qrReady=false;if(qrTimer)clearInterval(qrTimer);
   await prepare();const old=accounts.find(x=>x.id===id);
   return H.modal('扫码接入 115 · 完整向导',H.field('qr_name','账号名称',old?.name||'115 新账号')+H.field('qr_mount','独立挂载目录',old?.config.root||'/115-'+Date.now().toString(36))+H.select('qr_source','授权客户端',[['qandroid','115 管理客户端'],['web','115 网页端'],['ios','iOS'],['android','Android']], 'qandroid')+`<div class="auth-stages">① 生成二维码 → ② 手机确认 → ③ 加密保存 → ④ 创建挂载 → ⑤ 目录验证</div>${btn('cloud-qr-start','','显示二维码','primary')}<div id="cloud-qr-result"></div><p class="field-help">扫码确认后自动接入对应账号。相同客户端登录可能影响该账号已有会话；已验证的主账号不会被覆盖。</p>`,async()=>{if(!qrReady)throw new Error('账号尚未验证完成，请先扫码并等待目录验证通过')});
  }
  if(a==='cloud-qr-start'){
   const result=await H.api('cloud/auth/115/start','POST',{name:document.querySelector('[name=qr_name]').value,mount_path:document.querySelector('[name=qr_mount]').value,source:document.querySelector('[name=qr_source]').value});qrSession=result.id;
   document.querySelector('#cloud-qr-result').innerHTML=`<img src="${H.esc(result.image)}" alt="115 官方登录二维码" width="220" height="220"><p id="qr-stage" role="status">等待手机扫码并确认</p>${btn('cloud-qr-check','','刷新授权状态')}`;
   if(qrTimer)clearInterval(qrTimer);qrTimer=setInterval(()=>{if(!document.querySelector('#dialog').open){clearInterval(qrTimer);return}action('cloud-qr-check','',H).catch(e=>{document.querySelector('#qr-stage').textContent=e.message;clearInterval(qrTimer)})},5000);return;
  }
  if(a==='cloud-qr-check'){
   const result=await H.api('cloud/auth/'+qrSession+'/check','POST',{});document.querySelector('#qr-stage').textContent=result.message||result.state;qrReady=result.state==='ready';if(['ready','expired','cancelled','authorization_required','verification'].includes(result.state))clearInterval(qrTimer);return;
  }
  if(a==='notification-bot'){const result=await H.api('notifications/configure-bot','POST',{});H.toast('机器人资料已配置：@'+result.username);return}
  if(a==='notification-example'){
   const completed=(await H.api('jobs?state=completed')).items;
   return H.modal('发送真实入库示例到绑定频道',H.select('job_id','已完成且已核实的资源',completed.map(j=>[j.id,j.title]))+'<p>将发送该资源的真实封面、简介、季集和容量；此操作会向已绑定频道发出一条消息。</p>',async f=>H.api('notifications/preview-send','POST',{job_id:f.get('job_id')}));
  }
  if(a==='resource-filter'){filter=document.querySelector('[name=resource-status]').value;category=document.querySelector('[name=resource-category]').value;return}
  if(a==='resource-selected'||a==='resource-all'){
   const ids=a==='resource-selected'?Array.from(document.querySelectorAll('[data-resource-select]:checked')).map(x=>x.dataset.resourceSelect):[];
   const result=await H.api('resources/bulk-organize','POST',{ids,all_confirmed:a==='resource-all',category});H.toast(`已提交 ${result.submitted} 项，跳过 ${result.skipped} 项`);return;
  }
  if(a==='resource-scan'){await H.api('resources/scan','POST',{});H.toast('增量目录检查已排队，将按账号限速执行');return}
  if(a==='resource-location'){
   const r=resources.find(x=>x.id===id);return H.modal('资源地址与保存位置',`<dl class="path-list"><dt>资源地址 · ${H.esc(r.account||'本地')}</dt><dd>${H.esc(r.path)}</dd><dt>SSD 元数据</dt><dd>${H.esc(r.labels.metadata_path||'入库时生成')}</dd><dt>STRM / 本地映射</dt><dd>${H.esc(r.labels.library_path||'等待整理')}</dd><dt>NFO</dt><dd>${H.esc(r.labels.library_path?.replace(/\.[^.]+$/,'.nfo')||'等待整理')}</dd><dt>原生媒体 / 版本</dt><dd>${H.esc(r.emby_item_id||'未入库')} / ${H.esc(r.emby_source_id||'未识别')}</dd><dt>封面来源</dt><dd>${Object.entries(r.artwork||{}).map(([role,source])=>H.esc(({poster:'竖版海报',backdrop:'横版背景',season:'季海报',episode:'单集剧照'})[role]||role)+'：'+H.esc(({tmdb:'TMDB',tmdb_episode:'TMDB 单集',first_frame:'真实视频首帧',series_art_fallback:'系列图备用',placeholder:'通用备用图',local_art_fallback:'本地图片备用',local_frame_or_placeholder:'本地帧 / 备用竖版',series_poster_fallback:'系列海报备用'})[source]||source)).join('<br>')||'尚未记录；重刮后显示'}</dd><dt>副本保存至</dt><dd>${r.expires_at?H.fmtDate(r.expires_at):'长期保留'}</dd></dl><p class="field-help">跨盘副本共用原生媒体身份；网盘移动按稳定编号或强散列识别，不能确认的变动会提示人工复核。</p>`,null);
  }
  if(a==='resource-relocate'){
   const row=resources.find(x=>x.id===id);return H.modal('修复移动后的网盘文件路径',H.field('path','同账号内的新路径',row.path)+H.check('confirm_same_version','已核对为同一部 / 集、同一版本，原观看身份继续保留',false),async f=>H.api('resources/'+id+'/relocate','POST',{path:f.get('path'),confirm_same_version:f.has('confirm_same_version')}));
  }
  if(a==='library-provision'){const result=await H.api('libraries/provision','POST',{});H.toast('已补齐 '+result.created.length+' 个分类库');return}
  if(a==='job-attention'){
   const job=await H.api('jobs/'+id+'/attention');await prepare();
   return H.modal('处理任务 · '+job.title,`<div class="notice">${H.esc(job.error||'可检查执行范围、下载文件与存储策略')}</div><div class="actions wrap">${job.links.map(x=>`<a href="#${x.page}" data-close-dialog>${H.esc(x.label)} ↗</a>`).join('')}</div>${H.identityFields({...job.identity,title:job.title})}${H.field('episode','仅此集（留空按范围）',job.identity.episode||'','number')}${H.field('episode_end','结束集（可留空）',job.identity.episode_end||'','number')}${quality(job.policy.quality)}${storageFields(job.policy)}<details><summary>下载文件与请求范围</summary><p class="muted">需覆盖 ${job.expected.length} 个已播集；已分发部分 ${job.partial_imports} 项</p>${H.table(['文件','大小','进度'],job.files.map(x=>[H.esc(x.name),size(x.size),Math.round(Number(x.progress||0)*100)+'%']))}</details>`,async f=>H.api('jobs/'+id+'/resolve','POST',{title:f.get('title'),identity:{...H.identityData(f),...(f.get('episode')?{episode:Number(f.get('episode'))}:{}),...(f.get('episode_end')?{episode_end:Number(f.get('episode_end'))}:{})},policy:storageData(f,{...job.policy,quality:f.get('quality')})}));
  }
  if(a==='source-cleanup-retry')return H.modal('重试本地源处理','<p>按原任务和原文件凭证重试；当前状态、路径或保留策略不符时继续保留。</p>'+H.check('confirm','确认重试',false),async f=>H.api('download-cleanup/'+id+'/retry','POST',{confirm:f.has('confirm')}));
  if(a.startsWith('torrent-')){const operation=a.slice(8),item=downloads.find(x=>x.connector_id+'/'+x.hash===id);if(operation==='policy'){const options=[['inherit','继承全局'],['true','开启'],['false','关闭']];return H.modal('单种子保种与源文件策略',H.select('seed_enabled','继续保种',options,item.seed_override===null?'inherit':String(item.seed_override))+H.select('retain_source','保留本地保种源',options,item.retain_override===null?'inherit':String(item.retain_override))+'<p class="field-help">保种开启时保留源文件。先下后传且两者均关闭后，经上传、主盘和入库核验自动清理。纯本地留存不参与自动清理。</p>',async f=>H.api('downloads/'+id+'/policy','POST',Object.fromEntries(['seed_enabled','retain_source'].map(k=>[k,f.get(k)==='inherit'?null:f.get(k)==='true']))));}if(['delete','delete-all','cleanup'].includes(operation)){const all=operation==='delete-all',auto=operation==='cleanup';return H.modal(all?'删除种子与全部本地源':auto?'核验并清理本地源':'删除种子，保留文件','<p>任务正在执行时请先在流水线取消。'+(all?'将删除此种子及其独立下载目录内的文件；不删除网盘、元数据和STRM。':auto?'保种和保留源关闭、先下后传且主盘/入库完整时才执行；不满足则保留。':'只移除种子，文件明确保留，不会被全局自动清理再次删除。')+'</p>'+H.check('confirm','确认所选操作',false)+(all?H.field('confirm_name','输入完整种子名称确认','')+'<p>'+H.esc(item.name)+'</p>':''),async f=>{const r=await H.api('downloads/'+id+'/'+operation,'POST',{confirm:f.has('confirm'),confirm_name:f.get('confirm_name')||''});H.toast(r.message)});}return H.api('downloads/'+id+'/'+operation,'POST',{})}
  if(a==='pt-settings')return H.api('downloads/pt-settings','POST',{});
  if(a==='connector-delete'||a==='feed-delete')return H.modal(a==='feed-delete'?'移除资源订阅':'移除连接','<p>停止使用该连接或订阅，保留远端媒体文件和已入库资源。活动任务使用的连接需先处理任务。</p>'+H.check('confirm','确认移除',false),async f=>H.api((a==='feed-delete'?'feeds/':'connectors/')+id+'/delete','POST',{confirm:f.has('confirm')}));
  if(a==='certificate-delete')return H.modal('删除独立管理域名证书',H.field('confirm_domain','输入域名确认', '')+'<p class="field-help">必须先关闭公开入口，只删除媒体管家独立证书，不影响播放域名。</p>',async f=>H.api('system/action','POST',{action:'certificate_delete',body:{confirm_domain:f.get('confirm_domain')}}));
 }
 function quality(value){return H.select('quality','优先清晰度',[['2160p','4K / 2160p 优先'],['1080p','1080p'],['720p','720p'],['any','自动择优']],value||'2160p')}
 return {handles:p=>pages.has(p),hasAction:a=>actions.has(a),setup:h=>{H=h},render,action,prepare,storageFields,storageData,quality};
})();
