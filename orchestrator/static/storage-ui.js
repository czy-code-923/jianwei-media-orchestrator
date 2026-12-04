'use strict';
window.JWStorage=(()=>{
 let H;
 const bytes=n=>(Number(n||0)/1024**3).toFixed(2)+' GB';
 async function render(h){H=h;const d=await H.api('storage/inventory');return `<div class="card"><h2>本地视频为何仍占用空间</h2><p class="muted">上传暂存校验后自动删除；PT下载源、未完成下载和失败副本断点分别管理。元数据持续保存在SSD。</p><div class="monitor-grid">${Object.entries(d.areas).map(([k,v])=>`<div class="monitor-cell"><b>${{downloads:'下载源与未完成文件',staging:'上传及副本暂存',metadata:'海报与元数据'}[k]}</b><strong class="num">${bytes(v.allocated)}</strong><small>${v.files} 个文件 · 按实际磁盘占用统计</small></div>`).join('')}</div>${H.table(['下载内容','状态','实际占用','保留原因'],d.downloads.map(x=>[H.esc(x.title),H.badge(x.state),bytes(x.allocated),H.esc(x.reason)]))}<p class="field-help">稀疏预分配文件的标称大小可能大于实际占用。PT源只有在确认站点保种义务与远端凭证后才能清除，关闭继续保种不会自动取消站规。</p></div><div class="card"><h2>失败副本暂存</h2><p class="muted">仅清理已失败、无执行租约且主盘资源重新通过大小校验的完整独立副本；不删除原下载源或网盘文件。</p>${H.table(['媒体编号','暂存大小','检查结果','操作'],d.failed_replicas.map(x=>[H.esc(x.media_id),bytes(x.bytes),H.esc(x.reason),x.complete?`<button type="button" data-storage-clean="${H.esc(x.id)}">核实主盘并清理暂存</button>`:'断点未完整，保留']))}</div>`;}
 document.addEventListener('click',e=>{const b=e.target.closest('[data-storage-clean]');if(!b||!H)return;H.modal('清理失败副本的独立暂存',H.check('confirm','确认重新核实主盘后，只删除此失败副本本地暂存',false)+'<p>原下载源、PT种子、主盘及元数据保留；核验不通过时不删除。</p>',async f=>H.api('storage/replicas/'+b.dataset.storageClean+'/cleanup','POST',{confirm:f.has('confirm')}));});
 return {render};
})();
