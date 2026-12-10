"""Host-only bounded recovery. Never resurrect an intentionally stopped service.

Docker handles exited processes and host boots. This guard handles sustained
unhealthy processes and exact containers left stopped by interrupted maintenance.
It never creates containers, changes images, restores databases or calls clouds.
"""
import argparse
import datetime
import json
import os
import re
import stat
import subprocess
import time
import urllib.request
from pathlib import Path

PLANS = {
    'emby-cloud': ('/srv/emby-cloud', 'runtime/.maintenance.lock',
                   {'postgres': (), 'emby': (), 'backend': ('postgres',),
                    'webui': ('backend',), 'gateway': ('webui',), 'edge': ('gateway',),
                    'openstrm': (), 'openlist': ()}),
    'jianwei-media': ('/srv/jianwei-media', 'runtime/host/maintenance.lock',
                      {'database': (), 'openlist': (), 'downloader': (), 'collector': (),
                       'api': ('database',), 'worker': ('database',), 'scheduler': ('database',)}),
}


def command(args):
    return subprocess.check_output(args, timeout=25, stderr=subprocess.DEVNULL, text=True)


def inventory(project, root, run=command):
    ids = run(['docker', 'ps', '-aq', '--filter', 'label=com.docker.compose.project='+project]).split()
    rows = json.loads(run(['docker', 'inspect', *ids])) if ids else []
    allowed = PLANS[project][2]
    result = {}
    for row in rows:
        labels = row['Config'].get('Labels') or {}
        service = labels.get('com.docker.compose.service')
        if service not in allowed or labels.get('com.docker.compose.oneoff', '').lower() == 'true':
            continue
        if labels.get('com.docker.compose.project.working_dir') != str(root):
            raise ValueError('Container belongs to another deployment directory')
        if service in result:
            raise ValueError('Ambiguous service container')
        result[service] = row
    return result


def read(path, default):
    if path.is_symlink():
        raise ValueError('Recovery file must not be a link')
    if not path.exists():
        return default
    info = path.stat()
    if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1 or info.st_size > 65536:
        raise ValueError('Invalid recovery file')
    return json.loads(path.read_text())


def write(path, value):
    read(path, {})
    temporary = path.with_name(path.name+'.tmp-'+str(os.getpid()))
    fd = os.open(temporary, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o600)
    try:
        with os.fdopen(fd, 'w') as stream:
            json.dump(value, stream)
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(temporary, path)
        fd = os.open(path.parent, os.O_RDONLY | os.O_DIRECTORY)
        try:
            os.fsync(fd)
        finally:
            os.close(fd)
    finally:
        temporary.unlink(missing_ok=True)


def process_identity(pid):
    try:
        parts = Path('/proc/'+str(int(pid))+'/stat').read_text().rsplit(')', 1)[1].split()
        if parts[0] == 'Z':
            return None
        return [int(pid), parts[19], Path('/proc/sys/kernel/random/boot_id').read_text().strip()]
    except (OSError, ValueError, IndexError):
        return None


def capture(project, root, run=command, owner_pid=None):
    path = root/'runtime/service-recovery-journal.json'
    if read(path, {}).get('containers'):
        raise ValueError('Previous maintenance recovery is still pending')
    rows = inventory(project, root, run)
    value = {'project': project, 'created_at': time.time(), 'owner': process_identity(owner_pid) if owner_pid else None, 'containers': {
        key: row['Id'] for key, row in rows.items() if row['State']['Running']}}
    write(path, value)
    return value


def finish(project, root, run=command):
    path = root/'runtime/service-recovery-journal.json'
    value = read(path, {})
    rows = inventory(project, root, run)
    # A successfully recreated replacement also closes maintenance. Never
    # replace a failed/incomplete recovery receipt with an empty one.
    if all(rows.get(key, {}).get('State', {}).get('Running') for key in value.get('containers', {})):
        write(path, {})
        return True
    return False


def local_probe(url):
    try:
        request = urllib.request.Request(url, headers={'User-Agent': 'JianweiLocalHealth/1'})
        opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
        with opener.open(request, timeout=3) as response:
            return response.status == 200
    except Exception:
        return False


def healthy(project, key, row, probe=local_probe):
    state = row['State']
    if not state.get('Running') or state.get('Paused') or state.get('Restarting'):
        return False
    health = state.get('Health', {}).get('Status')
    if health:
        return health == 'healthy'
    if project == 'emby-cloud' and key == 'emby':
        return probe('http://127.0.0.1:18096/System/Info/Public')
    if project == 'emby-cloud' and key == 'webui':
        networks = row['NetworkSettings']['Networks']
        ip = networks.get('emby-cloud_default', {}).get('IPAddress', '')
        if not re.fullmatch(r'\d{1,3}(?:\.\d{1,3}){3}', ip):
            return False
        return probe('http://'+ip+':3000/')
    if project == 'emby-cloud' and key == 'gateway':
        return probe('http://127.0.0.1:13000/')
    if project == 'jianwei-media' and key == 'openlist':
        return probe('http://127.0.0.1:13102/api/public/settings')
    # No reliable liveness endpoint: process exit recovery remains Docker's
    # responsibility. Never restart a healthy worker merely because it is idle.
    return True


def reconcile(project, root, rows, state, journal, now, run=command, probe=local_probe):
    deps = PLANS[project][2]
    observed = {key: healthy(project, key, row, probe) for key, row in rows.items()}
    events = list(state.get('events', []))[-49:]
    tracking = state.setdefault('services', {})
    for key in deps:
        row = rows.get(key)
        if not row:
            continue
        previous = tracking.setdefault(key, {})
        if observed[key]:
            previous['failures'] = 0
            previous.pop('first_failure', None)
            continue
        if row['State'].get('Paused') or row['State'].get('Restarting'):
            continue
        if not all(observed.get(d, False) for d in deps[key]):
            continue
        running = row['State'].get('Running')
        restore = not running and journal.get('containers', {}).get(key) == row['Id']
        # Manual stop with no exact durable intent always stays stopped.
        if not running and not restore:
            continue
        starts = [x for x in previous.get('restarts', []) if now-x < 3600]
        previous['restarts'] = starts
        if starts and (now-starts[-1] < 600 or len(starts) >= 3):
            continue
        if running:
            try:
                began = datetime.datetime.fromisoformat(row['State']['StartedAt'].replace('Z', '+00:00')).timestamp()
            except (ValueError, KeyError):
                continue
            if now-began < 180:
                continue
            previous['failures'] = previous.get('failures', 0)+1
            previous.setdefault('first_failure', now)
            if previous['failures'] < 3 or now-previous['first_failure'] < 60:
                continue
        if restore:
            run(['docker', 'start', row['Id']])
        else:
            run(['docker', 'restart', '--time', '15', row['Id']])
        previous.update(restarts=starts+[now], failures=0)
        previous.pop('first_failure', None)
        events.append({'at': now, 'service': key, 'action': 'maintenance_resume' if restore else 'unhealthy_restart'})
        break  # One intervention per tick; allow dependencies to recover.
    return state | {'events': events, 'checked_at': now, 'healthy': observed}


def tick(project, root):
    import fcntl
    lock = root/PLANS[project][1]
    fd = os.open(lock, os.O_WRONLY | os.O_CREAT | os.O_NOFOLLOW, 0o600)
    with os.fdopen(fd, 'a') as stream:
        try:
            fcntl.flock(stream, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            return {'maintenance_active': True}
        if project == 'emby-cloud':
            command(['python3', str(root/'scripts/config-permissions.py'), '--root', str(root), '--repair'])
        state_path = root/'runtime/service-recovery-state.json'
        journal = read(root/'runtime/service-recovery-journal.json', {})
        owner = journal.get('owner')
        if owner and process_identity(owner[0]) == owner:
            return {'maintenance_active': True}
        if journal and (journal.get('project') != project or any(
            k not in PLANS[project][2] or not re.fullmatch('[a-f0-9]{64}', str(v))
            for k, v in journal.get('containers', {}).items())):
            raise ValueError('Invalid maintenance receipt')
        result = reconcile(project, root, inventory(project, root), read(state_path, {}), journal, time.time())
        write(state_path, result)
        if journal:
            finish(project, root)
        return result


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('action', choices=['capture', 'finish', 'tick'])
    parser.add_argument('--project', choices=PLANS, required=True)
    parser.add_argument('--owner-pid', type=int)
    args = parser.parse_args()
    if os.geteuid() != 0:
        raise SystemExit('Host root required')
    root = Path(PLANS[args.project][0])
    if root.is_symlink() or not root.is_dir() or (root/'runtime').is_symlink():
        raise ValueError('Unsafe deployment root')
    value = capture(args.project, root, owner_pid=args.owner_pid) if args.action == 'capture' else {'finish': finish, 'tick': tick}[args.action](args.project, root)
    print(json.dumps(value))


if __name__ == '__main__':
    os.umask(0o077)
    try:
        main()
    except Exception as error:
        # Container names, configuration and raw subprocess output can contain
        # credentials; keep the journal private and the system log minimal.
        raise SystemExit('Service recovery deferred: '+type(error).__name__) from None
