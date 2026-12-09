/* Persistent resource reading state and private recovery / directory controls. */
'use strict';
window.JWEnhancements=(()=>{
 let H,selected=new Set(),open=new Set(),allClosed=false;const esc=x=>H.esc(x);
 const button=(text,action,id='')=>`<button type="button" data-enhance="${action}" data-id="${esc(id)}">${text}</button>`;
 function resources(){
  const list=document.querySelector('.resource-cards');if(!list)return;
  for(const row of [...list.querySelectorAll('.resource-row')]){
   const input=row.querySelector('[data-resource-select]');if(!input)continue;
   const id=input.dataset.resourceSelect;input.disabled=false;input.checked=selected.has(id);
   const details=document.createElement('details');details.className='resource-row resource-fold';details.dataset.resourceId=id;details.open=!allClosed&&open.has(id);
   const summary=document.createElement('summary');summary.append(row.querySelector('.resource-main'));details.append(summary);details.append(row.querySelector('.actions'));row.replaceWith(details);
   details.addEventListener('toggle',()=>{if(details.open)open.add(id);else open.delete(id)});
   input.addEventListener('click',e=>e.stopPropagation());input.addEventListener('change',()=>{input.checked?selected.add(id):selected.delete(id);count()});
  }
  list.insertAdjacentHTML('beforebegin',`<div class="batch-bar resource-selection"><label><input type="checkbox" data-resource-page> 全选本页</label>${button('折叠全部','collapse')}${button('展开全部','expand')}${button('清空选择','clear-selection')+(!H.mini?button('修复所选外挂字幕','subtitles'):'')}<span data-resource-count></span><span class="muted">列表保持静止，点击右上刷新更新进度。</span></div>`);
  count();
 }
 function count(){const el=document.querySelector('[data-resource-count]');if(el)el.textContent='已选 '+selected.size+' 项';}
 async function recoverySettings(){const d=await H.api('security/recovery');H.modal('邮箱找回与安全验证',`<p>当前恢复邮箱：${esc(d.email||'未绑定')}。邮箱验证后才能找回本管理员密码，已启用的动态验证码仍需保留。</p>`+H.field('email','新恢复邮箱','','email')+H.field('password','当前媒体管家管理员密码','','password')+H.field('otp','动态验证码（已启用时填写）','')+H.field('code','邮箱验证码（先发送，再填写）','')+button('发送验证码','bind-email')+'<p class="field-help">验证码10分钟有效。修改邮箱需当前密码，验证码只存摘要；不在聊天发送密码。</p>',async f=>{if(!f.get('code'))throw Error('请先发送并填写邮箱验证码');const r=await H.api('security/recovery/email','POST',Object.fromEntries(f));H.toast(r.message)});}
 async function smtp(){const d=await H.api('security/recovery'),s=d.smtp||{};H.modal('恢复邮件服务',H.field('host','SMTP 主机',s.host||'')+H.field('port','端口',s.port||465,'number')+H.select('tls','加密连接',[['ssl','SSL/TLS'],['starttls','STARTTLS']],s.tls||'ssl')+H.field('username','发信账号',s.username||'')+H.field('password','SMTP授权码（留空保留）','','password')+H.field('from_address','发件地址',s.from||'','email')+H.field('current_password','当前管理员密码','','password')+H.field('otp','动态验证码（如启用）',''),async f=>H.api('security/recovery/smtp','PUT',{...Object.fromEntries(f),port:Number(f.get('port'))}));}
 async function routes(){const [d,a]=await Promise.all([H.api('libraries/folder-routes'),H.api('connectors')]);const accounts=a.items.filter(x=>x.kind==='openlist'&&!x.config.playback_helper_for);const row=(x={})=>`<div class="folder-route" data-route-id="${esc(x.id||crypto.randomUUID())}">${H.select('account_id','网盘账号',accounts.map(a=>[a.id,a.name]),x.account_id)}${H.field('path','完整网盘文件夹',x.path||accounts[0]?.config.root||'')}${H.select('library_id','专属 Emby 媒体库',d.libraries.map(l=>[l.id,l.name]),x.library_id)}${button('为目标库准备SSD目录','prepare-library')}${H.check('enabled','启用该目录专属入库',x.enabled!==false)}${button('删除此规则','remove-route')}</div>`;
 H.modal('专属文件夹 → 专属媒体库',`<p class="field-help">按账号和完整目录边界匹配，较深目录优先。停用规则保留绑定并暂停入库，不会落入公共分类。观看权限在用户管理系统的“Emby → 停用媒体库编号”控制。</p><details class="storage-picker"><summary>媒体库入库开关</summary>${d.libraries.map(l=>H.check('library-active:'+l.id,l.name+' · 允许入库',!(d.paused_library_ids||[]).includes(l.id))).join('')}</details>${(d.presets||[]).map(p=>`<article class="library-card"><strong>${esc(p.name)}</strong><p class="muted">${esc(p.note||'专属目录绑定')} · ${esc(p.cloud_path)}</p></article>`).join('')}<div id="folder-routes">${d.items.map(row).join('')}</div>`+button('添加文件夹规则','add-route'),async f=>{const items=[...document.querySelectorAll('.folder-route')].map(el=>({id:el.dataset.routeId,account_id:el.querySelector('[name=account_id]').value,path:el.querySelector('[name=path]').value,library_id:el.querySelector('[name=library_id]').value,enabled:el.querySelector('[name=enabled]').checked}));return H.api('libraries/folder-routes','PUT',{items,paused_library_ids:d.libraries.filter(l=>!f.has('library-active:'+l.id)).map(l=>l.id)})});
 document.querySelector('[data-enhance=add-route]').onclick=()=>document.querySelector('#folder-routes').insertAdjacentHTML('beforeend',row());
 }
 async function participation(id){const row=(await H.api('connectors')).items.find(x=>x.id===id);H.modal('账号启停与播放调度 · '+row.name,H.check('enabled','启用账号连接、索引与后台操作',row.enabled)+H.check('playback_enabled','参与新的播放分配',row.config.playback_enabled!==false)+H.check('receive_mirror','允许接收自动分流副本',row.config.receive_mirror!==false)+'<p class="field-help">连接关闭后不分配新播放和新操作；单独关闭播放不影响索引与写入。已经发给播放器的CDN直链无法由本系统强制撤销，实际观看仍以Emby事件为准。开启不会绕过原有授权或熔断。</p>',async f=>{const result=await H.api('gateway/accounts/'+id+'/participation','PUT',{enabled:f.has('enabled'),playback_enabled:f.has('playback_enabled'),receive_mirror:f.has('receive_mirror')});H.toast(result.message)});}
 async function mount(page,h){H=h;if(page==='resources')resources();
  if(page==='system'){const d=await H.api('system/status'),s=d.storage||{},p=s.policy||{};document.querySelector('#content').insertAdjacentHTML('beforeend',`<div class="card"><h2>备份与磁盘保留预算</h2><p>完整备份 ${s.backup_count||0} 份 · ${((s.backup_bytes||0)/1024**3).toFixed(2)} GiB</p><p class="field-help">可选只保留最新1份有效恢复点；新备份成功并校验后才轮换，1份模式不保留历史数据快照。使用流式加密，避免落地同体积明文tar；不清理媒体与网盘文件。</p><div class="actions">${button('保留预算','backup-policy')}${button('清理已确认的旧备份和镜像','backup-cleanup')}</div></div>`);}
  if(page==='libraries')document.querySelector('#content .actions')?.insertAdjacentHTML('beforeend',button('专属文件夹入库规则','folder-routes'));
  if(page==='metadata')document.querySelector('#content').insertAdjacentHTML('beforeend','<p class="field-help">剧集与影片资料可选来源：<a href="https://www.thetvdb.com/" target="_blank" rel="noreferrer">TheTVDB.com</a>。元数据与图片遵循各资料源许可；项目API授权不随公开源码分发。</p>');
  if(page==='security'){const d=await H.api('security/recovery');document.querySelector('#content').insertAdjacentHTML('beforeend',`<div class="card"><h2>邮箱找回密码</h2><p>${esc(d.email||'尚未验证恢复邮箱')} · 邮件服务${d.smtp_configured?'已配置':'待配置'}</p><div class="actions">${button('绑定 / 更换邮箱','recovery-settings')}${button('邮件服务设置','smtp')}</div></div>`);}
  if(page==='drives')for(const card of document.querySelectorAll('.drive-card')){const id=card.querySelector('[data-drive-action][data-id]')?.dataset.id;if(id)card.querySelector('.drive-primary-actions')?.insertAdjacentHTML('beforeend',button('启停 / 调度','participation',id));}
 }
 document.addEventListener('change',e=>{if(e.target.matches('[data-resource-page]')){for(const box of document.querySelectorAll('[data-resource-select]')){box.checked=e.target.checked;box.checked?selected.add(box.dataset.resourceSelect):selected.delete(box.dataset.resourceSelect)}count();}});
 document.addEventListener('click',async e=>{const el=e.target.closest('[data-enhance]');if(!el||!H)return;const action=el.dataset.enhance;try{
  if(action==='backup-policy'){const d=await H.api('system/status'),p=d.storage?.policy||{};H.modal('备份保留预算',H.check('enabled','成功备份后清理过期备份',p.enabled!==false)+H.field('backup_count','保留份数（1–30；1份模式仅最新恢复点）',p.backup_count||3,'number')+H.field('backup_budget_gb','备份容量软预算 GiB（恢复点优先于预算）',p.backup_budget_gb||16,'number'),async f=>H.api('system/action','POST',{action:'storage_policy',body:{enabled:f.has('enabled'),backup_count:Number(f.get('backup_count')),backup_budget_gb:Number(f.get('backup_budget_gb'))}}));}
  else if(action==='backup-cleanup'){H.modal('清理过期备份与历史镜像','<p>保留最近两份备份、当前回滚引用、在用容器镜像及最近两版媒体管家镜像。仅清理通过完整性与路径检查的旧备份，不删除数据库、视频、网盘或密钥。</p>',async()=>H.api('system/action','POST',{action:'storage_cleanup',body:{}}));}
  else if(action==='subtitles'){const ids=[...selected];if(!ids.length)throw Error('请先选择资源');const r=await H.api('resources/subtitles','POST',{ids:ids.slice(0,100)});H.toast(r.message);}
  else if(action==='collapse'||action==='expand'){allClosed=action==='collapse';for(const d of document.querySelectorAll('.resource-fold'))d.open=!allClosed;}
  else if(action==='clear-selection'){selected.clear();for(const x of document.querySelectorAll('[data-resource-select],[data-resource-page]'))x.checked=false;count();}
  else if(action==='prepare-library'){const lid=el.closest('.folder-route').querySelector('[name=library_id]').value;const r=await H.api('libraries/'+encodeURIComponent(lid)+'/ssd-directory','POST',{});H.toast(r.message);}
  else if(action==='folder-routes')await routes();else if(action==='remove-route')el.closest('.folder-route').remove();
  else if(action==='recovery-settings')await recoverySettings();else if(action==='smtp')await smtp();else if(action==='participation')await participation(el.dataset.id);
  else if(action==='bind-email'){const f=new FormData(document.querySelector('#editor'));f.delete('code');H.toast((await H.api('security/recovery/email','POST',Object.fromEntries(f))).message);}
 }catch(error){H.toast(error.message)}});
 // Login recovery has its own form and does not require a logged-in helper.
 document.addEventListener('DOMContentLoaded',()=>{});
 return {mount,selectedIds:()=>[...selected]};
})();
