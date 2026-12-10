"""Installed driver declarations and per-account evidence are separate facts."""
import time
from . import cloud,db

MODES={'direct':'302直链','proxy':'VPS代理','auto':'直链优先 / 代理备选','off':'仅存储，不参与播放'}

def mode(cfg):
    value=cfg.get('delivery_mode')
    if value in MODES:return value
    if cfg.get('stream_proxy_enabled') and cfg.get('redirect_compatible'):return 'auto'
    return 'proxy' if cfg.get('stream_proxy_enabled') else 'direct' if cfg.get('redirect_compatible') else 'off'

def declaration(name,definition):
    cfg=definition.get('config',definition) or {};low=name.lower()
    only=bool(cfg.get('only_proxy'));read_only=bool(low in ('quarktv','uctv') or cfg.get('read_only'))
    if low=='googledrive':note='当前GoogleDrive私有文件驱动返回Bearer鉴权请求头，走VPS代理；Google公开分享链接属于另一种接入方式。'
    elif low in ('quark','uc'):note='普通读写驱动：原文件下载通常需要Cookie或特定请求头；视频地址与会员条件不同，必须按样本验证，不能按网盘名称保证302。'
    elif low in ('quarktv','uctv'):note='TV只读驱动，可产生302候选地址；仍需核验账号、会员、UA及Range。'
    elif only:note='当前安装驱动声明仅代理；需开启账号流式代理并验证，不能把私有授权头发给播放器。'
    else:note='驱动未声明仅代理，可以进行302候选测试；是否可用以当前账号和文件验证结果为准。'
    return {'driver':name,'only_proxy':only,'direct_candidate':not only and not bool(cfg.get('only_indices')),'proxy_candidate':not bool(cfg.get('only_indices')),'prefer_proxy':bool(cfg.get('prefer_proxy')),'read_only':read_only,'write_declared':not read_only and not bool(cfg.get('no_upload')),'note':note}

def present(row,definition=None,native=None):
    cfg=row['config'];decl=declaration(cfg.get('driver',''),definition or {'config':cfg.get('provider_capabilities',{})})
    from .tv_playback import paired
    if paired(cfg):decl|={'only_proxy':False,'direct_candidate':True,'note':'Cookie挂载负责读写；已绑定'+cfg['tv_playback_driver']+'读取原文件302，共用此账号接口预算与播放槽位。'}
    policy=mode(cfg);direct=bool(cfg.get('redirect_compatible') and decl['direct_candidate'] and policy in ('direct','auto'))
    proxy=bool(cfg.get('stream_proxy_enabled') and policy in ('proxy','auto'))
    needs_auth=bool(row.get('health',{}).get('authorization_required') or cfg.get('managed_cloud') and native is None or native is not None and native.get('status')!='work')
    connection='authorization_required' if needs_auth else 'paused' if not row['enabled'] else 'ready' if row.get('health',{}).get('ok') or native is not None and native.get('status')=='work' else 'unchecked'
    state='both' if direct and proxy else 'direct' if direct else 'proxy' if proxy else 'off'
    if connection not in ('ready','unchecked') or cfg.get('playback_enabled') is False:state='off'
    if cfg.get('playback_helper_for') and not needs_auth:connection='paired';state='helper'
    health=row.get('health',{});probes=health.get('playback_probes',{})
    legacy=health.get('playback_probe',{})
    probes=dict(probes)
    if legacy:
        key=legacy.get('kind') or ('proxy' if legacy.get('proxy_verified') else 'playback')
        if key in ('playback','proxy','directory') and legacy.get('tested_at',0)>probes.get(key,{}).get('tested_at',0):probes[key]=legacy
    # Old and paired records use HEAD metadata compatibility rather than CDN
    # HEAD. Preserve that successful proof instead of showing "unverified".
    if not probes and legacy:probes={'proxy' if legacy.get('proxy_verified') else 'playback':legacy}
    for key,value in list(probes.items()):
        v=dict(value)
        if key=='playback' and v.get('range') and v.get('direct_link') and (v.get('head') or v.get('head_compat')):v['state']='passed'
        if key=='proxy' and v.get('proxy_verified'):v['state']='passed'
        probes[key]=v
    return {'policy':policy,'policy_label':'与主账号共用' if state=='helper' else MODES[policy],'state':state,'label':{'both':'直链 + 代理','direct':'302直链','proxy':'VPS代理','off':'不参与播放','helper':'已配对读取通道'}[state],'connection':connection,'direct_enabled':direct,'proxy_enabled':proxy,'declaration':decl,'probes':probes,'direct_backoff':health.get('direct_backoff_until',0)>time.time()}

def snapshot():
    with cloud.Control() as ctl:definitions=ctl.drivers();storages=ctl.storages()
    items=[];rows=db.connectors('openlist',enabled=False);by_id={str(r['id']):r for r in rows}
    for row in rows:
        native=next((s for s in storages if row['config'].get('managed_cloud') and s['mount_path']==row['config'].get('root')),None)
        parent=by_id.get(row['config'].get('playback_helper_for',''))
        parent=parent if parent and parent['config'].get('tv_playback_id')==str(row['id']) else None
        # Paired verification runs through the Cookie account's budget and TV
        # path. A child's pre-pair HEAD failure is no longer its current proof.
        proof_row=row|{'health':parent['health']} if parent else row
        playback=present(proof_row,definitions.get(row['config'].get('driver','')),native)
        playback['proof_account']=parent['name'] if parent else ''
        items.append({'id':str(row['id']),'name':row['name'],'enabled':row['enabled'],'config':row['config'],'last_test':row['last_test'],'playback':playback})
    from .replicas import policy
    return {'items':items,'drivers':[declaration(k,v) for k,v in sorted(definitions.items())],'redirect_only':bool(policy().get('redirect_only'))}

def install(app,admin):
    from fastapi import Depends
    @app.get('/api/cloud/capabilities',dependencies=[Depends(admin)])
    def capabilities():return snapshot()
