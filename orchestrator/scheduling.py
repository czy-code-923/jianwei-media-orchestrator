"""Conservative starting budgets, not provider promises or risk-control bypasses."""
PROFILES={
 '115':('115 / 115 Open',2,6,5,True),
 'aliyun':('阿里云盘',2,6,5,True),
 'onedrive':('OneDrive / SharePoint',2,8,3,True),
 'google':('Google Drive',2,6,5,False),
 'quark':('夸克',1,4,8,True),
 'baidu':('百度网盘',1,4,8,False),
 'pikpak':('PikPak',2,6,5,True),
 'webdav':('WebDAV',2,8,3,False),
 'generic':('其他网盘 / 未验证驱动',1,4,8,False),
}

def profile(driver=''):
    name=driver.lower()
    kind=next((k for k in PROFILES if k!='generic' and (k in name or k=='aliyun' and 'aliyu' in name)), 'generic')
    label,plays,starts,interval,redirect=PROFILES[kind]
    return {'provider':kind,'name':label,'play_max_concurrent':plays,'play_window_seconds':60,'play_max_starts':starts,'interval_seconds':interval,'concurrency':1,'transfer_concurrency':1,'link_ttl':30,'weight':1,'redirect_candidate':redirect,'note':'起始建议；需按会员权益、驱动实际响应和使用条款复核。429 退避优先，满额换健康等价副本，否则稍后重试。'}

def defaults(config):
    result=dict(config)
    for key,value in profile(result.get('driver','')).items():
        if key not in ('provider','name','redirect_candidate','note'):result.setdefault(key,value)
    result.setdefault('redirect_compatible',False)
    return result
