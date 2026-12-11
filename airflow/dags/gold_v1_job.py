"""Pure Gold DAG hand-off helpers; no Airflow, Spark or boto imports."""
from __future__ import annotations

import shlex
import subprocess


GOLD_MASTER = 'spark://spark-master-o3fs:7077'
DEFAULT_CONTAINER = 'asus-spark-iceberg-spark-master-o3fs-1'
DEFAULT_REPO = '/lakehouse'


class GoldNotReady(RuntimeError):
    """The Gold hand-off precondition failed."""


def ozone_credentials(config):
    """Ozone S3 endpoint + key pair for the Gold run, from the Airflow connection."""
    from airflow.sdk import Connection
    conn = Connection.get(config.connection_id)
    extra = conn.extra_dejson
    endpoint = extra.get('endpoint_url') or conn.host
    return {'endpoint': endpoint, 'access_key_id': conn.login, 'secret_access_key': conn.password}


def build_spark_submit_command(*, master_container=DEFAULT_CONTAINER,
                               repo_path=DEFAULT_REPO, output_root,
                               silver_catalog='silver_v2_local',
                               silver_namespace, silver_table='publication_v2',
                               silver_warehouse='s3a://lakehouse-silver',
                               gold_catalog='gold_v1_local',
                               gold_namespace, warehouse='s3a://lakehouse-gold',
                               silver_config='/lakehouse/silver-pilot/silver/v2/config/silver_v2.json',
                               gold_config='/run-reports/gold_v1_policy.json',
                               ozone_endpoint=None, access_key_id=None,
                               secret_access_key=None,
                               snapshot_id=None, write_iceberg=True,
                               extra_env=None):
    if not silver_warehouse.startswith('o3fs://lakehouse-silver.s3v/'):
        raise ValueError('Gold requires the native Silver O3FS warehouse')
    if not warehouse.startswith('o3fs://lakehouse-gold.s3v/'):
        raise ValueError('Gold requires the native Gold O3FS warehouse')
    if master_container != DEFAULT_CONTAINER:
        raise ValueError('Gold O3FS requires the O3FS Spark master container')
    env = {'PYTHONDONTWRITEBYTECODE': '1', 'GOLD_EXPECTED_MASTER': GOLD_MASTER}
    if ozone_endpoint:
        env['OZONE_S3_ENDPOINT'] = ozone_endpoint
    if access_key_id:
        env['AWS_ACCESS_KEY_ID'] = access_key_id
    if secret_access_key:
        env['AWS_SECRET_ACCESS_KEY'] = secret_access_key
    if extra_env:
        env.update(extra_env)
    argv = ['docker', 'exec']
    for name, value in env.items():
        argv += ['-e', f'{name}={value}']
    argv += [master_container, '/opt/spark/bin/spark-submit', '--master', GOLD_MASTER,
             '--deploy-mode', 'client', '--driver-memory', '1g',
             '--executor-memory', '1536m', '--executor-cores', '2',
             '--total-executor-cores', '2', '--conf', 'spark.ui.enabled=false',
             '--conf', 'spark.driver.host=asus-spark-iceberg-spark-master-o3fs-1',
             '--conf', 'spark.driver.bindAddress=0.0.0.0',
             '--conf', f'spark.executorEnv.PYTHONPATH={repo_path}/gold-pilot',
             f'{repo_path}/gold-pilot/gold/jobs/gold_v1.py', '--spark']
    args = [('--silver-catalog', silver_catalog), ('--silver-namespace', silver_namespace),
            ('--silver-table', silver_table), ('--silver-warehouse', silver_warehouse),
            ('--gold-catalog', gold_catalog), ('--gold-namespace', gold_namespace),
            ('--warehouse', warehouse), ('--silver-config', silver_config),
            ('--config', gold_config), ('--output', output_root)]
    for flag, value in args:
        argv += [flag, str(value)]
    if snapshot_id is not None:
        argv += ['--snapshot-id', str(snapshot_id)]
    if write_iceberg:
        argv.append('--write-iceberg')
    return argv, env


def command_string(argv):
    """Log a safe command: every docker -e value is masked."""
    output, mask = [], False
    for part in argv:
        if mask:
            output.append('***'); mask = False
        elif part == '-e':
            output.append('-e'); mask = True
        else:
            output.append(shlex.quote(part))
    return ' '.join(output)


def run_spark_submit(argv, timeout_seconds=9000):
    result = subprocess.run(list(argv), capture_output=True, text=True,
                            timeout=timeout_seconds)
    return result.returncode, result.stdout, result.stderr
