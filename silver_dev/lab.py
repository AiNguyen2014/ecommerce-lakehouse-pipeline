"""Guarded, interactive learning lab. No production Silver transformations."""
import argparse
import json
from pathlib import Path
import socket
import subprocess
import sys
import threading
import urllib.request

from silver_dev.manage import (WORKSPACE, REPOSITORY, preflight, docker_headroom, environment,
                               source_checks, run_id, save, run_logged)
from silver_dev.safety import exclusive_run, output_path, verify_file

NAME = 'silver-learning-lab'


def compose_args():
    return ['docker', 'compose', '--project-name', 'silver-learning', '--project-directory',
            str(WORKSPACE), '--file', str(WORKSPACE / 'compose.lab.yaml')]


def validate_config(config, inputs):
    if config.get('name') != 'silver-learning' or set(config.get('services', {})) != {'lab'}:
        raise ValueError('Unexpected learning project/service')
    service = config['services']['lab']
    if (service.get('image') != 'silver-dev-spark:3.5.7-iceberg1.10.0-b1'
            or service.get('user') != '185:185' or not service.get('read_only')
            or service.get('cpus') != 2 or service.get('pids_limit') != 256
            or str(service.get('mem_limit')) != '3758096384'
            or str(service.get('memswap_limit')) != '3758096384'):
        raise ValueError('Learning resource/isolation policy mismatch')
    if (service.get('privileged') or service.get('cap_add') or service.get('devices')
            or service.get('volumes_from') or service.get('network_mode')
            or service.get('cap_drop') != ['ALL']
            or service.get('security_opt') != ['no-new-privileges:true']):
        raise ValueError('Unexpected learning privilege or shared network')
    if set(service.get('networks', {})) != {'learning'} or not config.get('networks', {}).get('learning', {}).get('internal'):
        raise ValueError('Learning network must be private and internal')
    ports = service.get('ports', [])
    if (len(ports) != 1 or ports[0].get('host_ip') != '127.0.0.1'
            or str(ports[0].get('published')) != '4040'
            or ports[0].get('target') != 4040 or ports[0].get('protocol') != 'tcp'):
        raise ValueError('Only localhost:4040 may be published')
    expected = {str((WORKSPACE / p).resolve()): (target, ro) for p, target, ro in (
        ('learning', '/workspace/learning', True), ('config', '/workspace/config', True),
        ('runtime/lab', '/workspace/runtime', False), ('runtime/lab/tmp', '/tmp', False))}
    expected.update({str(Path(i['host']).resolve()): (i['container'], True) for i in inputs})
    actual = {}
    for volume in service.get('volumes', []):
        source = str(Path(volume.get('source', '')).resolve())
        if (source in actual or volume.get('type') != 'bind'
                or volume.get('bind', {}).get('create_host_path', False)):
            raise ValueError('Unexpected learning volume')
        actual[source] = (volume['target'], volume.get('read_only', False))
    if actual != expected:
        raise ValueError('Learning mounts must use isolated lab runtime and read-only inputs')


def validate():
    for name in ['tmp', 'home', 'logs', 'events', 'spark-local', 'warehouse', 'spark-warehouse', 'ivy', 'derby', 'checkpoints']:
        output_path(WORKSPACE, 'runtime/lab/' + name).mkdir(parents=True, exist_ok=True)
    source_checks()
    inputs = []
    for item in json.loads((WORKSPACE / 'config/pilot-inputs.json').read_text())['inputs']:
        path = (REPOSITORY / item['path']).resolve()
        if not path.is_relative_to(REPOSITORY / 'data/processed/hoanghamobile'):
            raise ValueError('Unexpected learning input')
        verify_file(path, item['sha256'], item['bytes'])
        inputs.append({'host': str(path), 'container': item['container']})
    result = subprocess.run(compose_args() + ['config', '--format', 'json'], check=True,
                            capture_output=True, text=True, encoding='utf-8',
                            env=environment('learning'), timeout=30)
    config = json.loads(result.stdout)
    validate_config(config, inputs)
    save(f'reports/{run_id()}/lab-compose-validation.json', {'status': 'passed', 'config': config})
    print('Learning Compose validated; no container started.')
    return config


def launch(batch=False):
    preflight()
    headroom = docker_headroom()
    with exclusive_run(WORKSPACE):
        config = validate()
        with socket.socket() as probe:
            probe.bind(('127.0.0.1', 4040))  # Fail clearly instead of silently choosing another UI port.
        identifier = run_id()
        before = source_checks()
        ui = {}
        done = threading.Event()

        def observe_ui():
            opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
            while not done.wait(0.3):
                try:
                    with opener.open('http://127.0.0.1:4040/api/v1/applications', timeout=2) as response:
                        applications = json.load(response)
                    if not any(app.get('name') == 'Silver-Learning-Lab' for app in applications):
                        continue
                    with opener.open('http://127.0.0.1:4040/SQL/', timeout=2) as response:
                        ui.update(status=response.status, applications=applications)
                    return
                except (OSError, ValueError):
                    continue

        command = compose_args() + ['run', '--rm', '--no-deps', '--service-ports', '--name', NAME]
        print('Spark UI: http://localhost:4040 (available while the SQL session is open)', flush=True)
        observer = threading.Thread(target=observe_ui, daemon=True)
        try:
            if batch:
                observer.start()
                command += ['-T', 'lab'] + config['services']['lab']['command'] + ['-f', '/workspace/learning/sql/verify.sql']
                run_logged(command, identifier)
                console = output_path(WORKSPACE, f'reports/{identifier}/console.log').read_text(encoding='utf-8')
                if ('CHECK_BRONZE_COUNT\t279' not in console or 'CHECK_SYNTHETIC_COUNT\t2' not in console
                        or ui.get('status') != 200):
                    raise RuntimeError('Learning SQL counts or live UI check failed; inspect console log')
            else:
                subprocess.run(command + ['lab'], check=True, env=environment(identifier))
        finally:
            done.set()
            if batch:
                observer.join(timeout=5)
            save(f'reports/{identifier}/learning-session.json',
                 {'mode': 'batch_check' if batch else 'interactive', 'before': before,
                  'after': source_checks(), 'ui': ui, **headroom})
        if batch:
            save(f'reports/{identifier}/learning-check.json', {'status': 'passed', 'bronze_rows': 279,
                 'synthetic_rows': 2, 'live_spark_ui_http_status': ui['status'], 'silver_implemented': False})
            print(f'Learning runtime check passed: reports/{identifier}/learning-check.json')


def shell():
    launch()


def check():
    launch(batch=True)


def stop():
    result = subprocess.run(['docker', 'inspect', '--format', '{{json .Config.Labels}}', NAME],
                            check=True, capture_output=True, text=True, timeout=30)
    labels = json.loads(result.stdout)
    if (labels.get('com.docker.compose.project') != 'silver-learning'
            or labels.get('com.docker.compose.service') != 'lab'):
        raise ValueError('Refusing to stop a container outside this learning project')
    subprocess.run(['docker', 'stop', NAME], check=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('command', choices=['validate', 'shell', 'check', 'stop'])
    args = parser.parse_args()
    try:
        {'validate': validate, 'shell': shell, 'check': check, 'stop': stop}[args.command]()
    except (OSError, ValueError, RuntimeError, subprocess.SubprocessError) as error:
        print(f'BLOCKED: {error}', file=sys.stderr)
        return 2
    return 0


if __name__ == '__main__':
    sys.exit(main())
