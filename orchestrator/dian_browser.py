"""Isolated UI collector: no database, no media mounts, no public listener."""
import asyncio,base64,hashlib,hmac,json,os,re,time
from urllib.parse import urlsplit
from fastapi import FastAPI,HTTPException,Request
from pydantic import BaseModel,Field
from .dian_codec import route

app=FastAPI(docs_url=None,redoc_url=None,openapi_url=None)
lock=asyncio.Lock()
ORIGIN='https://m.dian115.com'
class Query(BaseModel):
    action:str='search'
    media_type:str='tv'
    media_id:int=0
    season:int=0
    cookies:list[dict]=Field(default_factory=list,max_length=50)
    candidate:str=''
    allow_unlock:bool=False
    max_points:int=Field(default=0,ge=0,le=1000)

@app.get('/health')
def health():
    from pathlib import Path
    return {'ok':len(os.getenv('JW_BROWSER_TOKEN',''))>=32 and Path('/tmp/.X11-unix/X99').exists()}

def signature(title,scope,size,author):return hashlib.sha256('\0'.join((title,scope,str(size),author)).encode()).hexdigest()

def card_value(value):
    text=value['text'];titles=[s for s in value['titles'] if s and s not in ('已解锁次数','解锁积分','115 网盘分享')]
    title=titles[0] if titles else ''
    scope=next((s for s in text.splitlines() if re.search(r'第\s*\d+\s*季',s)),'')
    size=re.search(r'([\d.]+)\s*(TB|GB|MB|KB)\b',text,re.I)
    amount=int(float(size[1])*1024**({'KB':1,'MB':2,'GB':3,'TB':4}[size[2].upper()])) if size else 0
    author=text.splitlines()[0] if text else ''
    return {'id':signature(title,scope,amount,author),'raw_title':title,'scope':scope,'size':amount,'author':author,'unlocked':value['unlocked'],'cost':int(value['cost'] or 0),'quality':'2160p' if re.search(r'\b4K\b|2160',text,re.I) else '1080p' if '1080' in text else ''}

async def cards(page):
    raw=await page.locator('li.hd-share-card').evaluate_all("els=>els.slice(0,100).map(e=>({text:e.innerText,titles:Array.from(e.querySelectorAll('[title]')).map(n=>n.getAttribute('title')),cost:e.querySelector('[title=\"解锁积分\"]')?.textContent||'0',unlocked:Array.from(e.querySelectorAll('button')).some(b=>b.textContent.trim()==='查看')}))")
    return [card_value(v) for v in raw]

def normalize_cookies(values):
    out=[]
    for v in values:
        if v.get('domain','').lstrip('.') not in ('m.dian115.com','dian115.com'):raise ValueError('仅接受癫影域名的授权Cookie')
        if not v.get('name') or len(v.get('value',''))>16000:raise ValueError('Cookie格式无效')
        item={k:v[k] for k in ('name','value','domain','path','expires','httpOnly','secure','sameSite') if k in v}
        item.setdefault('path','/');out.append(item)
    return out

def cached_login_identity(values):
    # This is only the site's client-side navigation cache, never authorization.
    # Server /me must confirm the real session before a connection test passes.
    try:
        token=next(v['value'] for v in values if v['name']=='portal_token')
        part=token.split('.')[1];claims=json.loads(base64.urlsafe_b64decode(part+'='*(-len(part)%4)))
        uid=next(claims[k] for k in ('uid','user_id','id','sub') if str(claims.get(k,'')).isdigit() and int(claims[k])>0)
        return {'id':int(uid),'nickname':'已授权账号'}
    except (StopIteration,KeyError,IndexError,ValueError,TypeError):raise ValueError('登录Cookie缺少导航身份，请重新授权') from None

async def perform(q):
    from playwright.async_api import async_playwright
    async with async_playwright() as p:
        browser=await p.chromium.launch(executable_path='/usr/bin/chromium',headless=False,chromium_sandbox=True,args=['--disable-dev-shm-usage','--disable-background-networking','--disable-extensions'])
        context=await browser.new_context(accept_downloads=False,viewport={'width':1280,'height':900})
        try:
            values=normalize_cookies(q.cookies);await context.add_cookies(values)
            profile=cached_login_identity(values)
            await context.add_init_script("if(location.origin==='https://m.dian115.com')localStorage.setItem('portal_user',"+json.dumps(json.dumps(profile))+")")
            async def guard(r):
                host=urlsplit(r.request.url).hostname
                if r.request.resource_type in ('image','media','font') or host not in ('m.dian115.com','challenges.cloudflare.com'):await r.abort()
                else:await r.continue_()
            await context.route('**/*',guard)
            page=await context.new_page();page.set_default_timeout(20000)
            user_response=asyncio.get_running_loop().create_future()
            async def observe(response):
                if urlsplit(response.url).path=='/api/portal/auth/browser-challenge' and response.status==403 and not user_response.done():user_response.set_result(False)
                if urlsplit(response.url).path!='/api/portal/me' or user_response.done():return
                try:
                    data=await response.json();valid=response.status==200 and isinstance(data.get('user'),dict) and bool(data['user'].get('id'))
                except Exception:valid=False
                if not user_response.done():user_response.set_result(valid)
            page.on('response',observe)
            await page.goto(ORIGIN+'/me' if q.action in ('test','signin') else route(q.media_type,q.media_id,q.season),wait_until='domcontentloaded',timeout=35000)
            await page.get_by_role('button',name='账户菜单',exact=True).wait_for(timeout=25000)
            if q.action=='test':
                # A cached account button alone does not prove server auth.
                if not await asyncio.wait_for(user_response,25):raise ValueError('站点未确认登录或拒绝此服务器浏览器校验，请在正常网页核对授权；未绕过验证')
                return {'ok':True,'message':'网页登录有效；仅通过正常页面读取，不调用未获批OpenAPI'}
            if q.action=='signin':
                await page.get_by_role('link',name='签到',exact=True).click();await page.get_by_role('main').wait_for()
                text=await page.locator('body').inner_text()
                if '今日已签到' in text or '今天已签到' in text:return {'ok':True,'already':True}
                button=page.get_by_role('button',name=re.compile(r'^普通签到'))
                if await button.count()!=1:raise ValueError('签到页面已变化，请手动检查；未尝试幸运签到')
                await button.click();await page.get_by_text(re.compile('今日已签到|签到成功|今天已签到')).first.wait_for()
                return {'ok':True}
            await page.get_by_role('heading',level=1).wait_for()
            try:await page.locator('li.hd-share-card').first.wait_for(timeout=10000)
            except Exception:
                text=await page.locator('main').inner_text()
                if re.search(r'暂无.{0,8}分享|暂无.{0,8}资源|0\s*条',text):return {'items':[],'title':await page.get_by_role('heading',level=1).inner_text()}
                raise ValueError('资源卡片未加载，请检查站点状态') from None
            flat=page.get_by_role('button',name='逐条查看',exact=True)
            if await flat.count():await flat.click()
            values=await cards(page)
            title=await page.get_by_role('heading',level=1).inner_text()
            if q.action=='search':return {'items':values,'title':title}
            if q.action not in ('acquire','probe'):raise ValueError('不支持的操作')
            found=[(i,v) for i,v in enumerate(values) if v['id']==q.candidate]
            if len(found)!=1:raise ValueError('目标分享已变化或存在歧义，请重新检索')
            index,v=found[0];card=page.locator('li.hd-share-card').nth(index)
            if q.action=='probe':return {'candidate':v['id'],'unlocked':v['unlocked'],'cost':v['cost'],'title':title}
            if not v['unlocked'] and (not q.allow_unlock or v['cost']>q.max_points):raise ValueError('分享未解锁或超过积分预算，请先在站点解锁或调整授权预算')
            await card.get_by_role('button',name='查看' if v['unlocked'] else '获取',exact=True).click()
            await page.get_by_role('heading',name='核对目标资源',exact=True).wait_for()
            existing=page.get_by_role('button',name='解锁详情',exact=True)
            if await existing.count():await existing.click()
            else:
                button=page.get_by_role('button',name=re.compile(r'^解锁并查看'))
                await button.wait_for();label=await button.inner_text();price=re.search(r'(\d+)\s*积分',label)
                if not q.allow_unlock or not price or int(price[1])>q.max_points:raise ValueError('解锁价格已变化，未扣分')
                await button.click()
            dialog=page.get_by_role('dialog');await dialog.wait_for()
            text=await dialog.inner_text();links=re.findall(r'https://(?:115cdn|115)\.com/s/[A-Za-z0-9]+(?:\?[^\s<>]+)?',text)
            if not links:raise ValueError('已打开详情但没有有效115链接，请人工核对')
            return {'url':links[0],'candidate':v['id'],'title':title,'paid_points':0 if v['unlocked'] else v['cost']}
        finally:await context.close();await browser.close()

@app.post('/collect')
async def collect(request:Request):
    expected=os.getenv('JW_BROWSER_TOKEN','')
    if len(expected)<32 or not hmac.compare_digest(request.headers.get('authorization',''),'Bearer '+expected):raise HTTPException(401,'采集器鉴权失败')
    raw=await request.body()
    if len(raw)>65536:raise HTTPException(413,'请求过大')
    q=Query.model_validate_json(raw)
    if lock.locked():raise HTTPException(429,'采集器忙，请稍后重试')
    async with lock:
        try:return await asyncio.wait_for(perform(q),75)
        except (ValueError,asyncio.TimeoutError) as e:raise HTTPException(409,str(e)[:180] or '页面等待超时，请检查登录或验证') from None
        except Exception:raise HTTPException(409,'页面读取未完成，请检查登录、验证码或站点页面变化；未绕过验证') from None

if __name__=='__main__':
    import uvicorn,subprocess
    from pathlib import Path
    socket_dir=Path('/tmp/.X11-unix');socket_dir.mkdir(exist_ok=True);socket_dir.chmod(0o1777)
    os.environ['DISPLAY']=':99'
    display=subprocess.Popen(['Xvfb',':99','-screen','0','1280x900x24','-nolisten','tcp'],stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL)
    try:
        for _ in range(30):
            if Path('/tmp/.X11-unix/X99').exists():break
            if display.poll() is not None:raise RuntimeError('Browser display startup failed')
            time.sleep(.1)
        uvicorn.run(app,host='0.0.0.0',port=8087,access_log=False)
    finally:display.terminate();display.wait(timeout=5)
