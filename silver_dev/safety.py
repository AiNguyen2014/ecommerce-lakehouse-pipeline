"""Host-side development output and resource guards; not a JVM sandbox."""
import hashlib
import os
from contextlib import contextmanager
from pathlib import Path

GIB = 1024**3
MIN_AVAILABLE_MEMORY = 4 * GIB
MIN_FREE_DISK = 15 * GIB


@contextmanager
def exclusive_run(workspace):
    path = output_path(workspace, 'runtime/job.lock')
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open('a+b') as stream:
        if path.stat().st_size == 0:
            stream.write(b'0')
            stream.flush()
        stream.seek(0)
        try:
            if os.name == 'nt':
                import msvcrt
                msvcrt.locking(stream.fileno(), msvcrt.LK_NBLCK, 1)
            else:
                import fcntl
                fcntl.flock(stream.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError as error:
            raise RuntimeError('Another Silver development job is already running') from error
        try:
            yield
        finally:
            stream.seek(0)
            if os.name == 'nt':
                msvcrt.locking(stream.fileno(), msvcrt.LK_UNLCK, 1)
            else:
                fcntl.flock(stream.fileno(), fcntl.LOCK_UN)


def output_path(workspace, relative):
    workspace = Path(workspace).resolve(strict=True)
    relative = Path(relative)
    if relative.is_absolute() or not relative.parts or relative.parts[0] not in {'runtime', 'reports'}:
        raise ValueError('Output must be relative to runtime/ or reports/')
    resolved = (workspace / relative).resolve()
    # Keep the approved root lexical: a runtime/ junction must not redefine it.
    if not resolved.is_relative_to(workspace / relative.parts[0]) or not resolved.is_relative_to(workspace):
        raise ValueError('Output path escapes development write allowlist')
    return resolved


def check_resources(*, available_memory, free_disk):
    if available_memory < MIN_AVAILABLE_MEMORY:
        raise RuntimeError(f'Insufficient available memory: {available_memory} bytes; need {MIN_AVAILABLE_MEMORY}')
    if free_disk < MIN_FREE_DISK:
        raise RuntimeError(f'Insufficient free disk: {free_disk} bytes; need {MIN_FREE_DISK}')


def verify_file(path, sha256, size):
    path = Path(path)
    before = path.stat()
    digest = hashlib.sha256()
    with path.open('rb') as stream:
        for block in iter(lambda: stream.read(1024 * 1024), b''):
            digest.update(block)
    after = path.stat()
    if (before.st_size, before.st_mtime_ns) != (after.st_size, after.st_mtime_ns):
        raise ValueError(f'Input mutated during integrity check: {path.name}')
    if digest.hexdigest() != sha256 or after.st_size != size:
        raise ValueError(f'Input integrity mismatch: {path.name}')


def validate_compose(config, workspace, inputs):
    """Reject extra privileges, mounts and resource expansion in rendered Compose."""
    workspace = Path(workspace).resolve()
    if config.get('name') != 'silver-dev' or set(config.get('services', {})) != {'smoke'}:
        raise ValueError('Unexpected development project or service')
    service = config['services']['smoke']
    required = {'image': 'silver-dev-spark:3.5.7-iceberg1.10.0-b1', 'user': '185:185',
                'hostname': 'silver-dev-smoke',
                'read_only': True, 'network_mode': 'none', 'cpus': 2,
                'mem_limit': 3584 * 1024**2, 'memswap_limit': 3584 * 1024**2,
                'pids_limit': 256}
    # Compose v5 renders byte quantities as decimal strings in JSON.
    normalized = dict(service)
    for key in ('mem_limit', 'memswap_limit'):
        value = normalized.get(key)
        if isinstance(value, str) and value.isascii() and value.isdecimal():
            normalized[key] = int(value)
    if any(normalized.get(key) != value for key, value in required.items()):
        raise ValueError('Container isolation/resource policy differs from approved plan')
    hosts = service.get('extra_hosts')
    if hosts not in (['silver-dev-smoke=127.0.0.1'],
                     {'silver-dev-smoke': '127.0.0.1'},
                     {'silver-dev-smoke': ['127.0.0.1']}):
        raise ValueError('Isolated hostname must resolve only to loopback')
    if (service.get('privileged') or service.get('ports') or service.get('cap_add')
            or service.get('volumes_from') or service.get('devices') or service.get('use_api_socket')):
        raise ValueError('Unexpected privilege, network port or inherited resource')
    if (service.get('cap_drop') != ['ALL']
            or service.get('security_opt') != ['no-new-privileges:true']
            or service.get('logging', {}).get('driver') != 'none'):
        raise ValueError('Missing capability/security/log policy')
    expected = {str((workspace / name).resolve()): (target, readonly) for name, target, readonly in (
        ('code', '/workspace/code', True), ('config', '/workspace/config', True),
        ('runtime', '/workspace/runtime', False), ('reports', '/workspace/reports', False),
        ('runtime/tmp', '/tmp', False))}
    expected.update({str(Path(item['host']).resolve()): (item['container'], True) for item in inputs})
    actual = {}
    for volume in service.get('volumes', []):
        source = str(Path(volume.get('source', '')).resolve())
        if source in actual or volume.get('type') != 'bind':
            raise ValueError('Unexpected/duplicate volume type or source')
        if volume.get('bind', {}).get('create_host_path', False):
            raise ValueError('Automatic bind source creation is forbidden')
        actual[source] = (volume['target'], volume.get('read_only', False))
    if actual != expected:
        raise ValueError('Mount set differs from explicit development/input allowlist')
