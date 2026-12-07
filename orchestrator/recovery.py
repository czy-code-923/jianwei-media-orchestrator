"""Verified email recovery, bounded codes, TLS mail and session revocation."""
import hmac,re,secrets,smtplib,ssl,time
from email.message import EmailMessage
from email.utils import formataddr
from fastapi import Depends,HTTPException,Request
from pydantic import BaseModel,Field
from psycopg.types.json import Jsonb
from . import db,admin_accounts
from .security import digest,seal,unseal,password_hash


def email(value):
    value=value.strip().casefold()
    if len(value)>254 or not re.fullmatch(r"[^\s<>@]+@[^\s<>@]+\.[^\s<>@]+",value):raise HTTPException(400,'请输入有效邮箱')
    return value


def throttle(key,limit,seconds):
    with db.tx() as c:
        row=c.execute("INSERT INTO rate_limits(key,count,reset_at) VALUES(%s,1,now()+%s*interval '1 second') ON CONFLICT(key) DO UPDATE SET count=CASE WHEN rate_limits.reset_at<now() THEN 1 ELSE rate_limits.count+1 END,reset_at=CASE WHEN rate_limits.reset_at<now() THEN excluded.reset_at ELSE rate_limits.reset_at END RETURNING count",(key,seconds)).fetchone()
    if row['count']>limit:raise HTTPException(429,'操作频繁，请稍后重试')


def address(username):return unseal(db.setting('recovery_email:'+username,'' )).get('email','')


def send(to,code):
    cfg=unseal(db.setting('recovery_smtp',''))
    if not cfg.get('host') or not cfg.get('from'):raise HTTPException(503,'邮件服务尚未配置，请使用备用管理员或联系管理员')
    msg=EmailMessage();msg['Subject']='见微媒体管家 · 安全验证码';msg['From']=formataddr(('见微媒体管家',cfg['from']));msg['To']=to
    msg.set_content('你的安全验证码：'+code+'\n\n10分钟内有效，仅用于本次邮箱绑定或密码重置。请勿转发。如非本人操作，请忽略。')
    try:
        context=ssl.create_default_context()
        with (smtplib.SMTP_SSL(cfg['host'],int(cfg.get('port',465)),timeout=12,context=context) if cfg.get('tls','ssl')=='ssl' else smtplib.SMTP(cfg['host'],int(cfg.get('port',587)),timeout=12)) as client:
            if cfg.get('tls')=='starttls':client.starttls(context=context)
            if cfg.get('username'):client.login(cfg['username'],cfg.get('password',''))
            client.send_message(msg)
    except (OSError,smtplib.SMTPException):
        db.audit('recovery_mail_error','恢复邮件发送未成功，请检查邮件设置或服务器出站规则')
        raise HTTPException(503,'验证邮件暂未发送，请稍后重试或使用备用管理员') from None


def issue(username,purpose,to):
    throttle('mail-user:'+digest(username),3,1800);throttle('mail-global',15,3600)
    code=str(secrets.randbelow(1000000)).zfill(6);key=digest(username+'\0'+purpose)
    # Reserve before network I/O. Concurrent clicks cannot send multiple live codes.
    with db.tx() as c:
        row=c.execute("INSERT INTO recovery_codes(key,username,purpose,code_hash,address_hash,expires_at) VALUES(%s,%s,%s,%s,%s,now()+interval '10 minutes') ON CONFLICT(key) DO UPDATE SET code_hash=excluded.code_hash,address_hash=excluded.address_hash,attempts=0,expires_at=excluded.expires_at,created_at=now() WHERE recovery_codes.created_at<now()-interval '60 seconds' RETURNING key",(key,username,purpose,digest(code),digest(to))).fetchone()
    if not row:raise HTTPException(429,'验证码刚刚发送，请60秒后再试')
    try:send(to,code)
    except Exception:
        with db.tx() as c:c.execute('DELETE FROM recovery_codes WHERE key=%s AND code_hash=%s',(key,digest(code)))
        raise


def consume(c,username,purpose,to,code):
    key=digest(username+'\0'+purpose)
    row=c.execute('SELECT * FROM recovery_codes WHERE key=%s FOR UPDATE',(key,)).fetchone()
    valid=bool(row and row['expires_at'].timestamp()>time.time() and row['attempts']<5 and hmac.compare_digest(row['address_hash'],digest(to)) and hmac.compare_digest(row['code_hash'],digest(code)))
    if row:c.execute('UPDATE recovery_codes SET attempts=attempts+1 WHERE key=%s',(key,))
    if valid:c.execute('DELETE FROM recovery_codes WHERE key=%s',(key,))
    return valid


class Start(BaseModel):
    username:str=Field(min_length=1,max_length=100)
    email:str=Field(min_length=3,max_length=254)

class Reset(Start):
    code:str=Field(pattern=r'^\d{6}$')
    new_password:str=Field(min_length=12,max_length=200)
    otp:str=Field(default='',max_length=10)

class Bind(BaseModel):
    email:str=Field(max_length=254)
    password:str=Field(min_length=1,max_length=200)
    code:str=Field(default='',max_length=6)
    otp:str=Field(default='',max_length=10)

class SMTP(BaseModel):
    host:str=Field(min_length=1,max_length=253,pattern=r'^[A-Za-z0-9.-]+$')
    port:int=Field(default=465,ge=1,le=65535)
    tls:str=Field(default='ssl',pattern=r'^(ssl|starttls)$')
    username:str=Field(default='',max_length=254)
    password:str=Field(default='',max_length=500)
    from_address:str=Field(max_length=254)
    current_password:str=Field(min_length=1,max_length=200)
    otp:str=Field(default='',max_length=10)


def reauth(request,password,otp):
    from .management import verify_otp
    if not admin_accounts.check(request,password):raise HTTPException(403,'当前密码不正确')
    secret=db.setting(admin_accounts.totp_key(request),'')
    if secret and not verify_otp(unseal(secret)['secret'],otp):raise HTTPException(403,'动态验证码不正确')


def install(app,admin):
    @app.post('/api/recovery/start')
    def start(body:Start,request:Request):
        throttle('recovery-ip:'+request.client.host,5,600)
        to=email(body.email);record=admin_accounts.credential(body.username)
        if record and hmac.compare_digest(address(body.username),to):issue(body.username,'reset',to)
        return {'ok':True,'message':'若账号与已验证邮箱一致，验证码将发送；10分钟有效。'}

    @app.post('/api/recovery/reset')
    def reset(body:Reset,request:Request):
        throttle('reset-ip:'+request.client.host,10,600)
        to=email(body.email);record=admin_accounts.credential(body.username)
        from .management import verify_otp
        otp=db.setting('admin_totp' if body.username==admin_accounts.primary() else 'admin_totp:'+body.username,'')
        valid=False
        with db.tx() as c:
            if record and hmac.compare_digest(address(body.username),to):valid=consume(c,body.username,'reset',to,body.code)
            if valid and otp and not verify_otp(unseal(otp)['secret'],body.otp):valid=False
            if valid:
                hashed=password_hash(body.new_password)
                if record.get('primary'):c.execute("UPDATE settings SET value=%s,updated_at=now() WHERE key='admin_hash'",(Jsonb(hashed),))
                else:c.execute('UPDATE administrators SET password_hash=%s WHERE username=%s AND enabled',(hashed,body.username))
                c.execute('DELETE FROM sessions WHERE username=%s OR (%s AND coalesce(username,\'\')=\'\')',(body.username,bool(record.get('primary'))))
                db.audit('password_recovered','已验证邮箱并更新管理密码；该管理员旧会话已撤销',body.username,conn=c)
        if not valid:raise HTTPException(400,'验证码、账号或动态验证码不正确，或已过期')
        return {'ok':True,'message':'密码已更新，请使用新密码登录'}

    @app.get('/api/security/recovery',dependencies=[Depends(admin)])
    def info(request:Request):
        to=address(admin_accounts.current_name(request));cfg=unseal(db.setting('recovery_smtp',''))
        masked=(to[:2]+'***@'+to.split('@')[-1]) if to else ''
        return {'email':masked,'email_bound':bool(to),'smtp':{k:v for k,v in cfg.items() if k!='password'},'smtp_configured':bool(cfg.get('host'))}

    @app.post('/api/security/recovery/email',dependencies=[Depends(admin)])
    def bind(body:Bind,request:Request):
        reauth(request,body.password,body.otp);name=admin_accounts.current_name(request);to=email(body.email)
        if not body.code:issue(name,'bind',to);return {'ok':True,'message':'已向新邮箱发送验证码，请填写后再次确认'}
        with db.tx() as c:valid=consume(c,name,'bind',to,body.code)
        if not valid:raise HTTPException(400,'验证码不正确或已过期')
        db.save_setting('recovery_email:'+name,seal({'email':to}));db.audit('recovery_email','管理员恢复邮箱已验证并绑定',name)
        return {'ok':True,'message':'邮箱已验证，可用于找回密码'}

    @app.put('/api/security/recovery/smtp',dependencies=[Depends(admin)])
    def smtp(body:SMTP,request:Request):
        reauth(request,body.current_password,body.otp)
        cfg=unseal(db.setting('recovery_smtp',''))
        value={'host':body.host,'port':body.port,'tls':body.tls,'username':body.username,'from':email(body.from_address),'password':body.password or cfg.get('password','')}
        db.save_setting('recovery_smtp',seal(value));db.audit('recovery_smtp','管理恢复邮件服务已更新，凭据加密保存')
        return {'ok':True}
