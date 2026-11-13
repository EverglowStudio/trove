"""Direct subprocess contracts for the real v2 binary; no fake host or ACK."""
import contextlib
import fcntl
import hashlib
import json
import os
import pathlib
import subprocess
import sys
import tempfile
import time
import uuid

binary, case, root = sys.argv[1:]
root = pathlib.Path(root)
# Keep native browser discovery inside the fixture, including observer children.
environment = {'PATH': os.defpath, 'LANG': 'C.UTF-8',
               'TROVE_BROWSER_NATIVE_DIR': str(root / 'browser-native')}
metadata = json.loads((root / 'instance.json').read_bytes())
selected = json.loads((root / 'active.json').read_bytes())
binding_path = root / 'g' / selected['generation'] / 'generation.json'
binding = json.loads(binding_path.read_bytes())
data = binding_path.parent / 'data'
gates = [pathlib.Path(gate['path']) for gate in binding['source_gates']]
session = uuid.uuid4().hex
IDENTITY = ('protocol', 'action', 'request_id', 'instance_id', 'session_id',
            'artifact', 'instance_root', 'generation', 'generation_sha256',
            'data_root', 'target', 'format')


def request(action, **changes):
    value = dict(protocol='weft-product-runtime-v2', action=action,
                 request_id=uuid.uuid4().hex, instance_id=metadata['instance_id'],
                 session_id='offline' if action in ('check', 'init') else session,
                 instance_root=str(root), data_root=str(data), target=metadata['target'],
                 writer_lock_fd=None, source_lock_fds=[])
    value.update({key: selected[key] for key in ('artifact', 'format', 'generation', 'generation_sha256')})
    value.update(changes)
    return value


@contextlib.contextmanager
def locks(source_flags=os.O_RDONLY, lock_sources=True):
    with contextlib.ExitStack() as stack:
        writer = stack.enter_context((root / 'writer.lock').open('r+b'))
        fcntl.flock(writer, fcntl.LOCK_EX | fcntl.LOCK_NB)
        sources = []
        for gate in gates:
            fd = os.open(gate, source_flags | os.O_NOFOLLOW | os.O_NONBLOCK)
            stack.callback(os.close, fd)
            if lock_sources:
                fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            sources.append(fd)
        yield writer.fileno(), sources
        # Close only: LOCK_UN would release the child's identical OFD as well.


def spawn(value, writer=None, sources=(), change=None, quiet=False):
    with tempfile.TemporaryFile() as fd:
        value = dict(value, writer_lock_fd=writer,
                     source_lock_fds=[dict(role=gate['role'], fd=source)
                                      for gate, source in zip(binding['source_gates'], sources)])
        if change:
            change(value, fd.fileno())
        fd.write(json.dumps(value).encode()); fd.seek(0)
        process = subprocess.Popen(
            [binary, '--product-runtime-request-fd', str(fd.fileno())],
            pass_fds=tuple(dict.fromkeys((fd.fileno(),) + ((writer,) if writer is not None else ()) + tuple(sources))),
            stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL if quiet else subprocess.PIPE,
            stderr=subprocess.DEVNULL if quiet else subprocess.PIPE,
            start_new_session=True, env=environment)
        return process, value


def invoke(value, writer=None, sources=(), ok=True, change=None):
    process, sent = spawn(value, writer, sources, change)
    try:
        stdout, stderr = process.communicate(timeout=30)
        if not ok:
            assert process.returncode != 0 and not stdout, (stdout, stderr)
            return
        assert process.returncode == 0, stderr
        assert len(stdout) <= 65536
        reply = json.loads(stdout)
        assert all(reply.get(key) == sent[key] for key in IDENTITY), reply
        assert 'writer_lock_fd' not in reply and 'source_lock_fds' not in reply
        assert reply['ok'] is True and reply['healthy'] is True
        if sent['action'] in ('check', 'init', 'drain'):
            assert reply['closed'] is True and type(reply['pending']) is int and reply['pending'] == 0
        if sent['action'] == 'check':
            assert reply['read_only'] is True
        if sent['action'] == 'init':
            assert reply['initialized'] is True and reply['empty'] is False
            assert 'read_only' not in reply
        if sent['action'] == 'drain':
            assert reply['drained'] is True
        return reply
    finally:
        if process.poll() is None:
            process.kill(); process.wait()


def busy(path, shared=False):
    fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    try:
        try:
            fcntl.flock(fd, (fcntl.LOCK_SH if shared else fcntl.LOCK_EX) | fcntl.LOCK_NB)
            return False
        except BlockingIOError:
            return True
    finally:
        os.close(fd)


def facts(path):
    stat = path.lstat()
    return (stat.st_dev, stat.st_ino, stat.st_size, stat.st_mode, stat.st_uid,
            stat.st_gid, stat.st_nlink, stat.st_mtime_ns, stat.st_ctime_ns,
            hashlib.sha256(path.read_bytes()).hexdigest())


def snapshot(directory):
    # Only these small, newly created test directories are enumerated.
    return {str(path.relative_to(directory)): facts(path) if path.is_file() else 'directory'
            for path in directory.rglob('*')}


def starting(selection=None):
    (root / 'session.json').write_text(json.dumps(dict(
        selection or selected, schema='weft-product-session-v2', id=session, state='starting')))


def check():
    before = snapshot(data)
    cas = pathlib.Path(binding['cas']['root']) if gates else data / 'library/cas'
    old_cas = snapshot(cas) if cas.exists() else None
    old_gates = [facts(gate) for gate in gates]
    with locks() as (writer, sources):
        response = invoke(request('check'), writer, sources)
    assert response['initialized'] == (data / 'library').exists()
    assert response['empty'] != response['initialized']
    assert snapshot(data) == before, 'DB/WAL/SHM/layout changed during read-only check'
    assert (snapshot(cas) if cas.exists() else None) == old_cas, 'CAS changed during read-only check'
    assert [facts(gate) for gate in gates] == old_gates


def health(process=None):
    end = time.monotonic() + 15
    last_error = None
    while time.monotonic() < end:
        if process is not None and process.poll() is not None:
            stdout, stderr = process.communicate(timeout=30)
            raise AssertionError(f'real product run exited before health: status={process.returncode}, stdout={stdout!r}, stderr={stderr!r}')
        try:
            return invoke(request('health'))
        except AssertionError as error:
            last_error = error
            time.sleep(.03)
    raise AssertionError('real product health did not become available') from last_error


def unlocked():
    end = time.monotonic() + 15
    paths = [root / 'writer.lock'] + gates
    while any(busy(path) for path in paths) and time.monotonic() < end:
        time.sleep(.03)
    assert all(not busy(path) for path in paths), 'owned close did not release every gate'


def rejected_without_changes(value, change=None):
    before = snapshot(data)
    gate_facts = [facts(gate) for gate in gates]
    with locks() as (writer, sources):
        invoke(value, writer, sources, ok=False, change=change)
        assert all(busy(path) for path in [root / 'writer.lock'] + gates)
    assert snapshot(data) == before
    assert [facts(gate) for gate in gates] == gate_facts
    unlocked()


if case == 'readonly':
    check()
elif case == 'restart':
    starting()
    with locks() as (writer, sources):
        process, _ = spawn(request('run'), writer, sources)
    try:
        health(process)
        assert all(busy(path, shared=True) for path in [root / 'writer.lock'] + gates)
        invoke(request('drain'))
        stdout, stderr = process.communicate(timeout=30)
        assert process.returncode == 0 and not stdout, stderr
    finally:
        if process.poll() is None:
            process.terminate(); process.communicate(timeout=30)
    unlocked()
    check()
elif case == 'generation':
    check()
    for changes in ({'protocol': 'weft-product-runtime-v1'}, {'generation': 'd' * 32},
                    {'generation_sha256': 'd' * 64}, {'instance_root': str(root / 'g')},
                    {'data_root': str(root / 'data')}, {'unexpected': True}):
        rejected_without_changes(request('check', **changes))
    for missing in ('writer_lock_fd', 'source_lock_fds'):
        rejected_without_changes(request('check'), lambda value, fd, key=missing: value.pop(key))
    raw = binding_path.read_bytes()
    binding_path.write_bytes(raw + b'\n')
    rejected_without_changes(request('check'))  # semantic equality does not excuse changed bytes
    binding_path.write_bytes(raw)
    for filename in ('instance.json', 'generation.json'):
        path = root / filename if filename == 'instance.json' else binding_path
        original = path.read_bytes()
        path.write_text(json.dumps(dict(json.loads(original), unknown=True)))
        changed_hash = hashlib.sha256(path.read_bytes()).hexdigest() if path == binding_path else selected['generation_sha256']
        rejected_without_changes(request('check', generation_sha256=changed_hash))
        path.write_bytes(original)
    starting()
    for field, bad in [('artifact', 'b' * 64), ('format', 'other'), ('generation', 'e' * 32),
                       ('generation_sha256', 'e' * 64), ('schema', 'weft-product-selection-v1'), ('extra', True)]:
        (root / 'active.json').write_text(json.dumps(dict(selected, **{field: bad})))
        rejected_without_changes(request('run'))
    (root / 'active.json').write_text(json.dumps(selected))
    for field, bad in [('artifact', 'b' * 64), ('format', 'other'), ('generation', 'e' * 32),
                       ('generation_sha256', 'e' * 64), ('schema', 'weft-product-session-v1'), ('extra', True), ('drain', None), ('offline_check', None)]:
        value = dict(selected, schema='weft-product-session-v2', id=session, state='starting')
        value[field] = bad
        (root / 'session.json').write_text(json.dumps(value))
        rejected_without_changes(request('run'))
    # Inactive candidate init validates its binding without claiming active.
    active_bytes = (root / 'active.json').read_bytes()
    with locks() as (writer, sources):
        invoke(request('init', artifact='b' * 64), writer, sources)
    assert (root / 'active.json').read_bytes() == active_bytes
    check()
    rejected_without_changes(request('init'))  # no idempotent repair of an existing library

elif case == 'guards':
    check()
    rejected_without_changes(request('check'), lambda value, fd: value.update(source_lock_fds=[]))
    rejected_without_changes(request('check'), lambda value, fd: value['source_lock_fds'].reverse())
    rejected_without_changes(request('check'), lambda value, fd: value['source_lock_fds'].append(dict(role='other', fd=fd)))
    rejected_without_changes(request('check'), lambda value, fd: value['source_lock_fds'][0].update(fd=fd))
    rejected_without_changes(request('check'), lambda value, fd: value['source_lock_fds'][0].update(fd=value['writer_lock_fd']))
    rejected_without_changes(request('check'), lambda value, fd: value['source_lock_fds'][1].update(fd=value['source_lock_fds'][0]['fd']))
    rejected_without_changes(request('check'), lambda value, fd: value['source_lock_fds'][0].update(extra=True))
    # A valid lock belongs to one OFD; opening the same inode again is insufficient.
    with locks() as (writer, sources):
        other = os.open(gates[0], os.O_RDONLY | os.O_NOFOLLOW)
        try:
            invoke(request('check'), writer, [other, sources[1]], ok=False)
            assert all(busy(path) for path in gates)
        finally:
            os.close(other)
        with tempfile.TemporaryFile() as unrelated:
            fcntl.flock(unrelated, fcntl.LOCK_EX | fcntl.LOCK_NB)
            invoke(request('check'), writer, [unrelated.fileno(), sources[1]], ok=False)
        original = gates[0].with_name('saved-migration.lock')
        gates[0].rename(original)
        try:
            invoke(request('check'), writer, sources, ok=False)
            assert not gates[0].exists(), 'missing gate was created'
            gates[0].symlink_to(original)
            invoke(request('check'), writer, sources, ok=False)
            gates[0].unlink()
            gates[0].write_bytes(b'replacement inode')
            invoke(request('check'), writer, sources, ok=False)
            gates[0].unlink()
        finally:
            original.rename(gates[0])
    with locks(lock_sources=False) as (writer, sources):
        invoke(request('check'), writer, sources, ok=False)
        for source in sources:
            fcntl.flock(source, fcntl.LOCK_SH | fcntl.LOCK_NB)
        invoke(request('check'), writer, sources, ok=False)
        assert all(not busy(path, shared=True) for path in gates), 'shared source lock was upgraded'
    # Read-write inherited gates are rejected even when they own the right flock.
    for path in gates:
        path.chmod(0o600)
    with locks(source_flags=os.O_RDWR) as (writer, sources):
        invoke(request('check'), writer, sources, ok=False)
    assert list(data.iterdir()) == []
    unlocked()

elif case in ('external', 'startup'):
    check()
    if case == 'external':
        # A binding cannot silently fall back to an internal CAS, and a corrupt
        # referenced object is rejected in the bound external store itself.
        second = data / 'library/cas'
        second.mkdir()
        rejected_without_changes(request('check'))
        second.rmdir()
        object_path = next(path for path in (pathlib.Path(binding['cas']['root']) / 'objects').rglob('*') if path.is_file())
        original = object_path.read_bytes()
        object_path.write_bytes(b'!' * len(original))
        rejected_without_changes(request('check'))
        object_path.write_bytes(original)
        check()
    old_gates = [facts(gate) for gate in gates]
    cas = pathlib.Path(binding['cas']['root'])
    original_objects = snapshot(cas / 'objects') if (cas / 'objects').exists() else {}
    starting()
    if case == 'startup':
        (root / 's').write_bytes(b'not a socket')
        with locks() as (writer, sources):
            process, _ = spawn(request('run'), writer, sources)
        stdout, stderr = process.communicate(timeout=30)
        assert process.returncode != 0 and not stdout
        assert b'control target is not a socket' in stderr, stderr
        assert (root / 's').read_bytes() == b'not a socket'
        unlocked()
    else:
        # Actual old writer: SH intent followed by SH writers. Conversion EX
        # must not pretend to own this separate process's open descriptions.
        writer_code = '''import fcntl,os,sys
a,b=[os.open(p,os.O_RDONLY|os.O_NOFOLLOW) for p in sys.argv[1:]]
fcntl.flock(a,fcntl.LOCK_SH|fcntl.LOCK_NB); fcntl.flock(b,fcntl.LOCK_SH|fcntl.LOCK_NB)
os.close(a)
print("ready",flush=True); sys.stdin.read(); os.close(b)
'''
        old_writer = subprocess.Popen([sys.executable, '-B', '-c', writer_code, *map(str, gates)], stdin=subprocess.PIPE, stdout=subprocess.PIPE)
        try:
            assert old_writer.stdout.readline().strip() == b'ready'
            assert not busy(gates[0]) and busy(gates[1])
            with locks(lock_sources=False) as (writer, sources):
                fcntl.flock(sources[0], fcntl.LOCK_EX | fcntl.LOCK_NB)
                invoke(request('run'), writer, sources, ok=False)
        finally:
            old_writer.communicate(timeout=10)
        observer_code = '''import fcntl,json,os,pathlib,subprocess,sys,tempfile
binary,root,raw=sys.argv[1:]; root=pathlib.Path(root); request=json.loads(raw)
binding=json.loads((root/'g'/request['generation']/'generation.json').read_bytes())
with (root/'writer.lock').open('r+b') as writer, tempfile.TemporaryFile() as fd:
 fcntl.flock(writer,fcntl.LOCK_EX|fcntl.LOCK_NB)
 sources=[os.open(g['path'],os.O_RDONLY|os.O_NOFOLLOW|os.O_NONBLOCK) for g in binding['source_gates']]
 for source in sources: fcntl.flock(source,fcntl.LOCK_EX|fcntl.LOCK_NB)
 request['writer_lock_fd']=writer.fileno()
 request['source_lock_fds']=[dict(role=g['role'],fd=source) for g,source in zip(binding['source_gates'],sources)]
 fd.write(json.dumps(request).encode()); fd.seek(0)
 p=subprocess.Popen([binary,'--product-runtime-request-fd',str(fd.fileno())],pass_fds=(fd.fileno(),writer.fileno(),*sources),stdin=subprocess.DEVNULL,stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL,start_new_session=True)
 print(p.pid,flush=True); p.wait()
'''
        observer = subprocess.Popen([sys.executable, '-B', '-c', observer_code, binary, str(root), json.dumps(request('run'))], stdout=subprocess.PIPE, env=environment)
        try:
            assert observer.stdout.readline().strip().isdigit()
            health()
            observer.kill(); observer.wait(timeout=10)
            assert all(busy(path, shared=True) for path in gates), 'observer death released source gates'
            assert busy(root / 'writer.lock')
            # Health/drain carry no FD but still identify the exact generation.
            invoke(request('health', generation_sha256='e' * 64), ok=False)
            invoke(request('drain', generation='e' * 32), ok=False)
            assert all(busy(path, shared=True) for path in gates)
            invoke(request('health'))
            invoke(request('drain'))
            unlocked()
        finally:
            if observer.poll() is None:
                observer.terminate(); observer.wait(timeout=10)
            if busy(root / 'writer.lock'):
                invoke(request('drain'))
        # Normal restart acquires both original gates again.
        starting()
        with locks() as (writer, sources):
            process, _ = spawn(request('run'), writer, sources)
        try:
            health(process)
            assert all(busy(path, shared=True) for path in gates)
            invoke(request('drain'))
            stdout, stderr = process.communicate(timeout=30)
            assert process.returncode == 0 and not stdout, stderr
        finally:
            if process.poll() is None:
                process.terminate(); process.communicate(timeout=30)
        unlocked()
    assert not (data / 'library/cas').exists(), 'external generation created a second CAS'
    assert snapshot(cas / 'objects') == original_objects, 'existing object inode/bytes changed'
    assert [facts(gate) for gate in gates] == old_gates, 'existing gate metadata/bytes changed'
    check()
else:
    raise AssertionError(case)
