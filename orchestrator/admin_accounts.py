"""Independent recovery administrators; primary account remains compatible."""
from . import db
from .security import digest,password_check

def primary():return db.setting('admin_username','admin')

def credential(username):
    if username==primary():return {'username':username,'password_hash':db.setting('admin_hash',''),'totp':db.setting('admin_totp',''),'primary':True,'enabled':True}
    with db.tx() as c:return c.execute('SELECT * FROM administrators WHERE username=%s AND enabled',(username,)).fetchone()

def current_name(request):
    with db.tx() as c:row=c.execute('SELECT username FROM sessions WHERE token_hash=%s',(digest(request.cookies.get('jw_admin','')),)).fetchone()
    return (row or {}).get('username') or primary()

def check(request,password):
    record=credential(current_name(request))
    return bool(record and password_check(password,record['password_hash']))

def totp_key(request):
    name=current_name(request)
    return 'admin_totp' if name==primary() else 'admin_totp:'+name
