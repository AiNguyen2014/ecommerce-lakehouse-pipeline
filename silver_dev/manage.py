"""Run from repository root: python -B -m silver_dev.manage <command>."""
import argparse
import csv
import ctypes
import hashlib
import json
import logging
from logging.handlers import RotatingFileHandler
import os
from pathlib import Path
import shutil
import subprocess
import sys
import time
import urllib.request
import uuid
from datetime import datetime, timezone

from silver_dev.safety import check_resources, output_path, verify_file, validate_compose, exclusive_run

WORKSPACE = Path(__file__).resolve().parent
REPOSITORY = WORKSPACE.parent
AUDIT = REPOSITORY / 'eda/reports/silver_design_20261021'


def save(relative, value):
    path = output_path(WORKSPACE, relative)
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open('x', encoding='utf-8') as stream:
        json.dump(value, stream, indent=2, ensure_ascii=False)
        stream.write('\n')


def run_id():
    return datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%SZ') + '_' + uuid.uuid4().hex[:8]


def available_memory():
    if os.name == 'nt':
        class MemoryStatus(ctypes.Structure):
            _fields_ = [('length', ctypes.c_ulong), ('load', ctypes.c_ulong)] + [
                (name, ctypes.c_ulonglong) for name in ('total_phys', 'avail_phys', 'total_page',
                                                      'avail_page', 'total_virtual', 'avail_virtual', 'extended')]
        status = MemoryStatus()
        status.length = ctypes.sizeof(status)
        if not ctypes.windll.kernel32.GlobalMemoryStatusEx(ctypes.byref(status)):
            raise OSError('Cannot measure host memory')
        return status.avail_phys
    values = dict(line.split(':', 1) for line in Path('/proc/meminfo').read_text().splitlines())
    return int(values['MemAvailable'].split()[0]) * 1024


def preflight():
    # Docker Desktop defaults to the user system drive; also check dev workspace.
    # Record explicitly: the custom Docker backing disk location is not assumed verified.
    locations = [WORKSPACE.anchor]
    if os.name == 'nt':
        locations.append(Path.home().anchor)
    disks = {str(p): shutil.disk_usage(p).free for p in locations}
    observation = {'at_utc': datetime.now(timezone.utc).isoformat(),
                   'available_memory_bytes': available_memory(), 'disk_free_bytes': disks,
                   'required_memory_bytes': 4 * 1024**3, 'required_disk_bytes': 15 * 1024**3,
                   'docker_backing_disk_verified': False}
    try:
        check_resources(available_memory=observation['available_memory_bytes'], free_disk=min(disks.values()))
    except RuntimeError as error:
        observation.update(status='blocked', reason=str(error))
    else:
        observation['status'] = 'host_ready_docker_headroom_still_required'
    save(f'reports/{run_id()}/preflight.json', observation)
    print(json.dumps(observation, indent=2))
    if observation['status'] == 'blocked':
        raise RuntimeError(observation['reason'])
    return observation


def dependencies():
    lock = json.loads((WORKSPACE / 'config/dependencies.lock.json').read_text())['iceberg']
    vendor = (WORKSPACE / 'vendor').resolve()
    if not vendor.is_relative_to(WORKSPACE):
        raise ValueError('Vendor directory escapes workspace')
    vendor.mkdir(exist_ok=True)
    target = vendor / lock['filename']
    if target.exists():
        verify_file(target, lock['sha256'], target.stat().st_size)
        return
    temporary = vendor / (lock['filename'] + '.' + uuid.uuid4().hex + '.part')
    hashes = {name: hashlib.new(name) for name in ('sha256', 'sha512')}
    count = 0
    with urllib.request.urlopen(lock['url'], timeout=30) as response, temporary.open('xb') as stream:
        for block in iter(lambda: response.read(1024 * 1024), b''):
            count += len(block)
            if count > lock['max_bytes']:
                raise ValueError('Dependency exceeds approved maximum size')
            stream.write(block)
            for digest in hashes.values():
                digest.update(block)
    if any(digest.hexdigest() != lock[name] for name, digest in hashes.items()):
        raise ValueError('Dependency checksum mismatch; untrusted .part retained, not installed')
    # Recheck vendor containment immediately before publishing the verified file.
    if vendor.resolve() != vendor or target.exists():
        raise ValueError('Dependency destination changed during download')
    temporary.rename(target)
    save(f'reports/{run_id()}/dependency.json', {'filename': target.name, 'bytes': count,
         'sha256': hashes['sha256'].hexdigest(), 'sha512': hashes['sha512'].hexdigest(), 'verified': True})
    print(f'Verified dependency: {target.name} ({count} bytes)')


def environment(identifier):
    env = {key: value for key, value in os.environ.items() if not key.startswith('COMPOSE_')}
    env.update(COMPOSE_DISABLE_ENV_FILE='1', SILVER_RUN_ID=identifier)
    return env


def compose_args():
    return ['docker', 'compose', '--project-name', 'silver-dev', '--project-directory',
            str(WORKSPACE), '--file', str(WORKSPACE / 'compose.yaml')]


def source_checks():
    with (AUDIT / 'SOURCE_INTEGRITY_BASELINE.csv').open(encoding='utf-8-sig', newline='') as stream:
        rows = list(csv.DictReader(stream))
    for row in rows:
        path = (REPOSITORY / row['path']).resolve()
        if not path.is_relative_to(REPOSITORY):
            raise ValueError('Source baseline path escapes repository')
        verify_file(path, row['sha256'], int(row['bytes']))
    return {'verified_files': len(rows), 'scope': 'Checkpoint A enumerated immutable inputs/control/code'}


def validate():
    for name in ['tmp', 'home', 'logs', 'events', 'spark-local', 'warehouse', 'spark-warehouse', 'ivy', 'derby', 'checkpoints']:
        output_path(WORKSPACE, 'runtime/' + name).mkdir(parents=True, exist_ok=True)
    output_path(WORKSPACE, 'reports').mkdir(exist_ok=True)
    source_checks()
    pilot = json.loads((WORKSPACE / 'config/pilot-inputs.json').read_text())
    inputs = []
    for item in pilot['inputs']:
        path = (REPOSITORY / item['path']).resolve()
        if not path.is_relative_to(REPOSITORY / 'data/processed/hoanghamobile'):
            raise ValueError('Unexpected pilot input source')
        verify_file(path, item['sha256'], item['bytes'])
        inputs.append({'host': str(path), 'container': item['container']})
    rendered = subprocess.run(compose_args() + ['config', '--format', 'json'], env=environment('validation'),
                              check=True, capture_output=True, text=True, encoding='utf-8', timeout=30)
    config = json.loads(rendered.stdout)
    validate_compose(config, WORKSPACE, inputs)
    save(f'reports/{run_id()}/compose-validation.json', {'status': 'passed', 'config': config})
    print('Rendered Compose validated: explicit mounts, resources and isolation')


def run_logged(arguments, identifier):
    log_path = output_path(WORKSPACE, f'reports/{identifier}/console.log')
    log_path.parent.mkdir(parents=True, exist_ok=True)
    handler = RotatingFileHandler(log_path, maxBytes=10 * 1024**2, backupCount=3, encoding='utf-8')
    logger = logging.getLogger('silver-dev.' + identifier)
    logger.setLevel(logging.INFO)
    logger.addHandler(handler)
    logger.propagate = False
    try:
        with subprocess.Popen(arguments, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                              env=environment(identifier), text=True, encoding='utf-8', errors='replace') as process:
            for line in process.stdout:
                logger.info(line.rstrip())
            result = process.wait()
        if result:
            raise RuntimeError(f'Docker command failed ({result}); see {log_path}')
    finally:
        logger.removeHandler(handler)
        handler.close()


def docker_headroom():
    if os.name == 'nt':
        # Engine must already be running. Do not start a stopped WSL distro.
        subprocess.run(['docker', 'info', '--format', '{{.ServerVersion}}'], check=True,
                       capture_output=True, timeout=30)
        result = subprocess.run(['wsl', '-d', 'docker-desktop', '--', 'cat', '/proc/meminfo'],
                                check=True, capture_output=True, timeout=30)
        values = dict(line.split(':', 1) for line in result.stdout.decode('utf-8').splitlines() if ':' in line)
        memory = int(values['MemAvailable'].split()[0]) * 1024
        if memory < 4 * 1024**3:
            raise RuntimeError(f'Insufficient WSL available memory: {memory} bytes; need 4 GiB')
        return {'wsl_available_memory_bytes': memory}
    return {'wsl_available_memory_bytes': None, 'note': 'Native Linux host preflight used'}


def build():
    preflight()
    headroom = docker_headroom()
    validate()
    lock = json.loads((WORKSPACE / 'config/dependencies.lock.json').read_text())
    dependency = WORKSPACE / 'vendor' / lock['iceberg']['filename']
    verify_file(dependency, lock['iceberg']['sha256'], dependency.stat().st_size)
    identifier = run_id()
    started = time.monotonic()
    try:
        run_logged(compose_args() + ['--progress', 'plain', 'build', 'smoke'], identifier)
    finally:
        save(f'reports/{identifier}/source-integrity.json', source_checks())
    result = subprocess.run(['docker', 'image', 'inspect', '--format', '{{.Id}}',
                             'silver-dev-spark:3.5.7-iceberg1.10.0-b1'], check=True,
                            capture_output=True, text=True, timeout=30)
    save(f'reports/{identifier}/build.json', {'status': 'passed', 'derived_image_id': result.stdout.strip(),
         'base_image': lock['base_image'], 'wall_seconds': time.monotonic() - started, **headroom})
    source_checks()
    print(f'Build passed: reports/{identifier}/build.json')


def smoke():
    preflight()
    headroom = docker_headroom()
    validate()
    identifier = run_id()
    before = source_checks()
    try:
        run_logged(compose_args() + ['run', '--rm', '--no-deps', '--name',
                   'silver-dev-smoke-' + identifier.lower(), 'smoke'], identifier)
    finally:
        after = source_checks()
        save(f'reports/{identifier}/source-integrity.json', {'before': before, 'after': after, **headroom})
    report = output_path(WORKSPACE, f'reports/{identifier}/smoke.json')
    if not report.is_file() or json.loads(report.read_text())['status'] != 'passed':
        raise RuntimeError(f'Missing or failed smoke evidence in reports/{identifier}')
    print(f'Smoke passed: {report}')


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('command', choices=['preflight', 'dependencies', 'validate', 'build', 'smoke'])
    args = parser.parse_args()
    try:
        action = {'preflight': preflight, 'dependencies': dependencies, 'validate': validate,
                  'build': build, 'smoke': smoke}[args.command]
        if args.command in {'build', 'smoke', 'dependencies'}:
            with exclusive_run(WORKSPACE):
                action()
        else:
            action()
    except (OSError, ValueError, RuntimeError, subprocess.SubprocessError) as error:
        print(f'BLOCKED: {error}', file=sys.stderr)
        return 2
    return 0


if __name__ == '__main__':
    sys.exit(main())
