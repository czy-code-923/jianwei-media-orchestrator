"""115 stable-ID resolution without walking an uncached OpenList directory.

The provider response is still bound to the account, file ID, name and size;
anonymous Range verification is mandatory before any URL reaches a player.
"""
import json,os,posixpath,re,time
import httpx
from . import db
from .adapters import UpstreamError,CloudObjectMissing,DirectFileDenied,account_slot,anonymous_media_link


def cache_key(resource,account):
    from .security import digest
    signature=[str(account['id']),resource['path'],resource['size'],resource['provider_hash'],str(resource.get('provider_file_id',''))]
    return 'native-file:'+digest(json.dumps(signature)),signature


def remember(resource,account,fid,pc):
    from .security import seal
    key,signature=cache_key(resource,account)
    db.save_setting(key,seal({'signature':signature,'fid':fid,'pc':pc,'at':time.time()}))


def download(account,file_id,pickcode,name,size,ua,priority=False):
    from p115cipher import rsa_encrypt,rsa_decrypt
    from .feeds import Share115
    from .network_pool import provider_client
    from .security import endpoint
    from .play_deadline import timeout
    from .mirror_runtime import urgent
    if not str(file_id).isdigit() or not re.fullmatch(r'[a-zA-Z0-9]{10,30}',str(pickcode)):
        raise UpstreamError('115文件编号或取源凭证无效',permanent=True)
    key=os.urandom(16);payload=rsa_encrypt(json.dumps({'pickcode':pickcode}).encode(),key).decode()
    endpoint('https://proapi.115.com/app/chrome/downurl')
    with account_slot(account,'link' if priority else 'api'),provider_client() as client:
        bounded=timeout()
        kwargs={'timeout':bounded} if bounded is not None else {'timeout':httpx.Timeout(6,connect=3,write=6,pool=2)} if urgent.get() else {}
        r=client.post('https://proapi.115.com/app/chrome/downurl',params={'t':int(time.time())},data={'data':payload},headers={'Cookie':Share115(account).cookie,'User-Agent':ua},**kwargs)
        if r.status_code!=200:raise UpstreamError('115稳定编号取源暂未完成',r.status_code,120)
        if len(r.content)>131072:raise UpstreamError('115取源响应超过安全预算',permanent=True)
        try:
            data=r.json()
            if data.get('state') is not True:
                code=int(data.get('errno') or 0)
                if code==990001:
                    from .adapters import CloudAuthorizationExpired
                    raise CloudAuthorizationExpired()
                if code in (20018,31001):raise CloudObjectMissing()
                raise UpstreamError('115未确认此文件的下载权限',code,120)
            values=json.loads(rsa_decrypt(data['data'].encode(),key))
        except (ValueError,TypeError,KeyError):raise UpstreamError('115取源响应未通过校验') from None
    value=values.get(str(file_id)) if isinstance(values,dict) else None
    if not isinstance(value,dict) or value.get('file_name')!=name or int(value.get('file_size',-1))!=size:
        raise UpstreamError('115取源身份与原资源不一致，未下发直链',permanent=True)
    url=value.get('url')
    if not isinstance(url,dict) or not url.get('url'):raise DirectFileDenied()
    link=anonymous_media_link(url['url'],ua)
    if link.verified_total_size!=size:raise UpstreamError('115原文件大小校验不符，未下发直链',permanent=True)
    return link


def resolve(resource,account,ua,priority=True):
    from .cloud_mirrors import file_info
    from .feeds import Share115
    from .security import digest,seal,unseal
    if account['config'].get('driver')!='115 Cloud' or not resource.get('provider_hash'):
        return None
    key,signature=cache_key(resource,account)
    cached=unseal(db.setting(key,''))
    if cached.get('signature')==signature and 0<=time.time()-cached.get('at',0)<120:
        fid,pc=cached['fid'],cached['pc']
    else:
        api,fid,value=file_info(resource,account,details=True,priority=priority)
        pc=value.get('pc') or value.get('pick_code') or value.get('pickcode')
        if not pc:return None
        db.save_setting(key,seal({'signature':signature,'fid':fid,'pc':pc,'at':time.time()}))
    return download(account,fid,pc,posixpath.basename(resource['path']),resource['size'],ua,priority=priority)
