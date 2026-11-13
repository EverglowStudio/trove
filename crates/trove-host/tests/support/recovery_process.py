"""Real finite Recover subprocess contracts; this file never implements maintenance."""
import contextlib
import fcntl
import hashlib
import json
import os
import pathlib
import subprocess
import sys
import tempfile
import uuid

binary, case, root = sys.argv[1:]
root = pathlib.Path(root)
selected = json.loads((root / 'active.json').read_bytes())
metadata = json.loads((root / 'instance.json').read_bytes())
binding_path = root / 'g' / selected['generation'] / 'generation.json'
binding = json.loads(binding_path.read_bytes())
data = binding_path.parent / 'data'
gates = [pathlib.Path(gate['path']) for gate in binding['source_gates']]
cas = pathlib.Path(binding['cas']['root']) if gates else data / 'library/cas'
IDENTITY = ('protocol', 'action', 'request_id', 'instance_id', 'session_id',
            'artifact', 'instance_root', 'generation', 'generation_sha256',
            'data_root', 'target', 'format')
RESULT = dict(ok=True, healthy=True, closed=True, pending=0,
              recovered=True, checked=True, read_only=False)


def facts(path):
    stat = path.lstat()
    return (stat.st_dev, stat.st_ino, stat.st_size, stat.st_mode, stat.st_nlink,
            stat.st_mtime_ns, stat.st_ctime_ns, hashlib.sha256(path.read_bytes()).hexdigest())


def snapshot(path):
    return {str(p.relative_to(path)): facts(p) if p.is_file() else 'directory'
            for p in path.rglob('*')}


def busy(path):
    with path.open('rb') as probe:
        try:
            fcntl.flock(probe, fcntl.LOCK_SH | fcntl.LOCK_NB)
            return False
        except BlockingIOError:
            return True


def session(state):
    value = dict(selected, schema='weft-product-session-v2',
                 id=uuid.uuid4().hex, state=state)
    (root / 'session.json').write_text(json.dumps(value))
    return value


def invoke(action='recover', ok=True, change=None, writer_shared=False):
    with contextlib.ExitStack() as stack:
        writer = stack.enter_context((root / 'writer.lock').open('r+b'))
        fcntl.flock(writer, (fcntl.LOCK_SH if writer_shared else fcntl.LOCK_EX) | fcntl.LOCK_NB)
        sources = []
        for gate in gates:
            source = os.open(gate, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
            stack.callback(os.close, source)
            fcntl.flock(source, fcntl.LOCK_EX | fcntl.LOCK_NB)
            sources.append(source)
        value = dict(protocol='weft-product-runtime-v2', action=action,
                     request_id=uuid.uuid4().hex, instance_id=metadata['instance_id'],
                     session_id='offline', instance_root=str(root), data_root=str(data),
                     target=metadata['target'], writer_lock_fd=writer.fileno(),
                     source_lock_fds=[dict(role=g['role'], fd=fd)
                                      for g, fd in zip(binding['source_gates'], sources)])
        value.update({key: selected[key] for key in ('artifact', 'format', 'generation', 'generation_sha256')})
        if action == 'run':
            value['session_id'] = json.loads((root / 'session.json').read_bytes())['id']
        with tempfile.TemporaryFile() as request:
            if change:
                change(value, request.fileno())
            request.write(json.dumps(value).encode()); request.seek(0)
            process = subprocess.Popen(
                [binary, '--product-runtime-request-fd', str(request.fileno())],
                pass_fds=(request.fileno(), writer.fileno(), *sources),
                stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                start_new_session=True,
                env={'PATH': os.defpath, 'LANG': 'C.UTF-8',
                     'TROVE_BROWSER_NATIVE_DIR': str(root / 'browser-native')})
            try:
                stdout, stderr = process.communicate(timeout=30)
                if not ok:
                    assert process.returncode != 0 and not stdout, (stdout, stderr)
                    if writer_shared:
                        assert not busy(root / 'writer.lock'), 'shared writer was upgraded'
                    return
                assert process.returncode == 0, stderr
                assert len(stdout) <= 65536
                reply = json.loads(stdout)
                assert all(reply.get(key) == value[key] for key in IDENTITY), reply
                if action == 'recover':
                    assert set(reply) == set(IDENTITY) | set(RESULT), reply
                    for key, expected in RESULT.items():
                        assert type(reply[key]) is type(expected) and reply[key] == expected, reply
                else:
                    assert reply['read_only'] is True and reply['closed'] is True
                    assert type(reply['pending']) is int and reply['pending'] == 0
                assert all(busy(p) for p in [root / 'writer.lock', *gates])
                return reply
            finally:
                # Test teardown only, never the production observation policy.
                if process.poll() is None:
                    process.kill(); process.wait()


def reject(action='recover', change=None, writer_shared=False):
    before, objects = snapshot(data), snapshot(cas)
    identity = [(p, p.read_bytes()) for p in [root / 'active.json', binding_path]]
    gate_facts = [facts(p) for p in gates]
    invoke(action, ok=False, change=change, writer_shared=writer_shared)
    assert snapshot(data) == before, 'rejected admission wrote DB/WAL/SHM/layout'
    assert snapshot(cas) == objects, 'rejected admission wrote CAS'
    assert [facts(p) for p in gates] == gate_facts
    assert all(p.read_bytes() == raw for p, raw in identity)


def recover():
    paths = [root / 'active.json', root / 'instance.json', binding_path]
    if (root / 'session.json').exists():
        paths.append(root / 'session.json')
    identity = [(p, p.read_bytes()) for p in paths]
    objects, gate_facts = snapshot(cas), [facts(p) for p in gates]
    invoke()
    assert all(p.read_bytes() == raw for p, raw in identity), 'adapter changed selection/session'
    assert snapshot(cas) == objects, 'maintenance wrote CAS'
    assert [facts(p) for p in gates] == gate_facts
    assert not busy(data / 'library/host.lock')
    before = snapshot(data)
    invoke('check')
    assert snapshot(data) == before, 'post-recovery check wrote DB/WAL/SHM'


if case in ('empty', 'rejected'):
    reject()
elif case == 'admission':
    reject(writer_shared=True)
    for changes in ({'format': 'trove-p22-v2-root5-items6-body2-jobs1-management1-cas02'},
                    {'protocol': 'weft-product-runtime-v1'}, {'session_id': '1' * 32},
                    {'artifact': 'f' * 64}, {'extra': True}, {'writer_lock_fd': None}):
        reject(change=lambda value, fd, changes=changes: value.update(changes))
    for missing in ('writer_lock_fd', 'source_lock_fds'):
        reject(change=lambda value, fd, key=missing: value.pop(key))
    reject(change=lambda value, fd: value.update(writer_lock_fd=fd))
    if gates:
        reject(change=lambda value, fd: value.update(source_lock_fds=[]))
        reject(change=lambda value, fd: value['source_lock_fds'].reverse())
        reject(change=lambda value, fd: value['source_lock_fds'][0].update(fd=fd))
        reject(change=lambda value, fd: value['source_lock_fds'][0].update(fd=value['writer_lock_fd']))
        reject(change=lambda value, fd: value['source_lock_fds'][1].update(fd=value['source_lock_fds'][0]['fd']))
    for changes in ({'schema': 'weft-product-session-v1'}, {'extra': True},
                    {'generation': 'f' * 32}, {'id': 'offline'}, {'state': 'unknown'}):
        value = session('running'); value.update(changes)
        (root / 'session.json').write_text(json.dumps(value))
        reject()
    (root / 'session.json').unlink()
    with (data / 'library/host.lock').open('rb') as host:
        fcntl.flock(host, fcntl.LOCK_EX | fcntl.LOCK_NB)
        reject()
    object_path = next(p for p in (cas / 'objects').rglob('*') if p.is_file())
    original = object_path.read_bytes()
    try:
        object_path.write_bytes(b'!' * len(original))
        reject()
    finally:
        object_path.write_bytes(original)
elif case == 'clean':
    recover()  # An initialized generation need not have a session yet.
    for state in ('starting', 'running', 'drained', 'stopped'):
        session(state)
        recover()
elif case == 'pending':
    session('starting')
    reject('check')
    reject('run')
    recover()
else:
    raise AssertionError(case)
