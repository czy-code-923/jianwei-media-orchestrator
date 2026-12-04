import base64
import hashlib
import hmac
import ipaddress
import json
import os
import re
import socket
from pathlib import Path, PurePosixPath
from urllib.parse import urlsplit

from cryptography.fernet import Fernet
from .config import ROOT

class GuardError(ValueError):
    @property
    def safe_message(self):
        return str(self) if str(self) in {'必须使用允许目录内的绝对路径','路径包含符号链接','路径不是普通文件','路径超出允许目录','必须是普通文件','网盘路径无效','网盘路径超出账号目录','请填写网盘内文件路径，不是分享链接','只允许无凭据的 HTTP(S) 地址','出站域名不在允许列表中','域名解析失败','出站地址被安全规则阻止'} else '路径或出站地址未通过安全检查'

class EndpointUnavailable(GuardError):
    safe_message='连接目标暂时无法解析，可能正在重启或更新；稍后自动重试'

def key():
    p = ROOT / 'master.key'
    if not p.exists():
        p.parent.mkdir(parents=True, exist_ok=True)
        try:
            fd = os.open(p, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
            with os.fdopen(fd, 'wb') as f:
                f.write(Fernet.generate_key())
        except FileExistsError:
            pass
    return Fernet(p.read_bytes())

def seal(value):
    return key().encrypt(json.dumps(value).encode()).decode()

def unseal(value):
    return json.loads(key().decrypt(value.encode())) if value else {}

def digest(value):
    return hashlib.sha256(value.encode()).hexdigest()

def password_hash(value, salt=None):
    salt = salt or os.urandom(16).hex()
    return salt + ':' + hashlib.pbkdf2_hmac('sha256', value.encode(), bytes.fromhex(salt), 600000).hex()

def password_check(value, encoded):
    return hmac.compare_digest(password_hash(value, encoded.split(':')[0]), encoded)

def local_path(value, roots, exists=True):
    p = Path(value)
    if not p.is_absolute() or '..' in p.parts:
        raise GuardError('必须使用允许目录内的绝对路径')
    # 检查每一级，resolve 后再验证无法检测位于根内的符号链接。
    for part in [p, *p.parents]:
        if part.is_symlink():
            raise GuardError('路径包含符号链接')
    resolved = p.resolve(strict=exists)
    if exists and not p.lstat().st_mode & 0o100000:
        raise GuardError('路径不是普通文件')
    if not any(resolved.is_relative_to(Path(r).resolve()) and resolved != Path(r).resolve() for r in roots):
        raise GuardError('路径超出允许目录')
    if exists and not resolved.is_file():
        raise GuardError('必须是普通文件')
    return resolved

def cloud_path(value, root='/'):
    p = PurePosixPath(value)
    if not value.startswith('/') or '\\' in value or '\x00' in value or '..' in p.parts:
        raise GuardError('网盘路径无效')
    if not p.is_relative_to(PurePosixPath(root)):
        raise GuardError('网盘路径超出账号目录')
    return str(p)

def account_path(value,root='/'):
    """Accept a provider-internal absolute path or an already mounted path."""
    if not value or value.startswith(('http:','https:')):raise GuardError('请填写网盘内文件路径，不是分享链接')
    cloud_path(value)
    base=PurePosixPath(cloud_path(root))
    path=PurePosixPath(value)
    return cloud_path(str(path if path.is_relative_to(base) else base.joinpath(value.lstrip('/'))),str(base))

def endpoint(value, allow_private=False, hosts=None):
    u = urlsplit(value)
    if u.scheme not in ('https', 'http') or not u.hostname or u.username or u.password or u.fragment:
        raise GuardError('只允许无凭据的 HTTP(S) 地址')
    if hosts and u.hostname.lower() not in hosts:
        raise GuardError('出站域名不在允许列表中')
    try:
        addresses = {ipaddress.ip_address(v[4][0]) for v in socket.getaddrinfo(u.hostname, u.port or 443)}
    except OSError as e:
        raise EndpointUnavailable('域名解析失败') from e
    for a in addresses:
        if a.is_link_local or a.is_multicast or a.is_unspecified or (not allow_private and not a.is_global):
            raise GuardError('出站地址被安全规则阻止')
    return value.rstrip('/')

def safe_name(value):
    return re.sub(r'[<>:"/\\|?*\x00-\x1f]', '_', value).strip('. ')[:160] or '未命名'

def redacted_error(exc):
    # 上游响应、URL query 和凭据从不进入审计。
    return getattr(exc, 'safe_message', None) or type(exc).__name__
