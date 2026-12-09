"""Conservative starting budgets, not provider promises or risk-control bypasses."""
PROFILES={
 '115':('115 / 115 Open',3,30,3,True),
 'aliyun':('阿里云盘',2,30,5,True),
 'onedrive':('OneDrive / SharePoint',2,30,3,True),
 'google':('Google Drive',2,30,5,False),
 'quark':('夸克',2,30,5,False),
 'uc':('UC',2,20,5,False),
 'baidu':('百度网盘',1,20,8,False),
 'pikpak':('PikPak',2,30,5,True),
 'webdav':('WebDAV',2,30,3,False),
 'generic':('其他网盘 / 未验证驱动',1,20,8,False),
}

def profile(driver=''):
    name=driver.lower()
    if name in ('uc','uctv'):name='uc'
    kind=next((k for k in PROFILES if k!='generic' and (k in name or k=='aliyun' and 'aliyu' in name)), 'generic')
    label,plays,starts,interval,redirect=PROFILES[kind]
    if 'quarktv' in name or driver.lower()=='uctv':redirect=True
    return {'provider':kind,'name':label,'play_max_concurrent':plays,'play_reserved_slots':0,'play_window_seconds':60,'play_max_starts':starts,'interval_seconds':interval,'concurrency':1,'transfer_concurrency':1,'link_ttl':180,'playback_limit':plays,'background_limit':1,'probe_limit':1,'weight':1,'redirect_candidate':redirect,'note':'均衡起始建议，非供应商保证；3槽及以下通常不需预留，4槽以上可留1槽。资料探测计入后台共享上限，全服务器同时最多1次Emby探测。新观看按可用容量比例、权重、健康和延迟分配；健康的现有会话保持原账号。429退避优先，无健康等价副本时稍后重试。'}

def defaults(config):
    result=dict(config)
    for key,value in profile(result.get('driver','')).items():
        if key not in ('provider','name','redirect_candidate','note'):result.setdefault(key,value)
    result.setdefault('redirect_compatible',False)
    result.setdefault('stream_proxy_enabled',False)
    result.setdefault('background_reserved_slots',1)
    return result
