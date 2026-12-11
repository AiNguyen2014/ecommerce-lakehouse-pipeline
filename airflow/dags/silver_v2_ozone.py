"""Thin DAG: run the Silver v2 Ozone branch after the transfer DAG committed a batch.

The DAG triggers (or is submitted) after ``lakehouse_transfer_batch`` /
``lakehouse_transfer_crawler`` commits a crawler batch to Ozone. It does two
things and nothing else:
  1. verify each requested Ozone category prefix is committed (``_SUCCESS``
     marker + a schema-version-2 ``transfer_manifest.json`` that agrees with
     the prefix) via the Ozone S3 connection;
  2. launch the existing Silver job through ``spark-submit`` inside the Spark
     master container. No Spark/Ozone data logic lives here.

Credentials come from the ``ozone_s3`` Airflow connection; the Ozone endpoint
reaches the running Ozone S3G service. The namespace stays on the test
pattern until the rollout is approved.
"""
import json
import logging
import shlex
from datetime import datetime, timedelta, timezone

import pendulum
from airflow.sdk import DAG, Param, get_current_context, task

from lakehouse_transfer.config import TransferConfig
from silver_v2_ozone_job import (
    SilverOzoneNotReady, build_spark_submit_command, command_string,
    ozone_unit_committed,
)

LOGGER = logging.getLogger(__name__)
CONFIG = TransferConfig.from_env()

# The O3FS overlay is installed only on the dedicated Spark master used by
# the proven Bronze -> Silver route. S3A is intentionally not the default:
# Iceberg HadoopCatalog metadata renames are not reliable through Ozone S3G.
SPARK_MASTER_CONTAINER = 'asus-spark-iceberg-spark-master-o3fs-1'
SPARK_REPO_PATH = '/lakehouse'  # the repo path mounted into the Spark container
SPARK_OUTPUT_ROOT = '/lakehouse/silver_v2_ozone_output'
ICEBERG_WAREHOUSE = 'o3fs://lakehouse-silver.s3v/silver_v2_prod/warehouse'
ACCEPTANCE_WAREHOUSE = 'o3fs://lakehouse-silver-acceptance.s3v/silver_v2_acceptance/warehouse'


def ozone_credentials_for(config):
    from silver_v2_ozone_job import ozone_credentials
    return ozone_credentials(config)


with DAG(
    dag_id='silver_v2_ozone',
    dag_display_name='silver_v2_ozone',
    description='Run the Silver v2 Ozone branch after a transfer batch commits to Ozone',
    start_date=pendulum.datetime(2026, 11, 11, 0, 0, tz='Asia/Ho_Chi_Minh'),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    max_active_tasks=2,
    is_paused_upon_creation=True,
    default_args={'owner': 'data-engineering', 'retries': 1, 'retry_delay': timedelta(minutes=5)},
    params={
        'profile': Param('production', enum=['production', 'acceptance_qualityfix']),
        'ingest_date': Param(None, type=['null', 'string'], format='date'),
        'batch_id': Param(None, type=['null', 'string'], pattern='^[A-Za-z0-9][A-Za-z0-9_-]{0,127}$'),
        'units': Param([], type='array', uniqueItems=True, maxItems=232,
                       description='Ozone category prefixes to verify and process; empty = all units of the batch',
                       items={'type': 'object', 'required': ['source', 'category'], 'additionalProperties': False,
                              'properties': {'source': {'type': 'string'}, 'category': {'type': 'string'}}}),
        'namespace': Param('silver_v2_prod_main', type='string',
                           pattern='^silver_v2_(test|prod|acceptance)_[A-Za-z0-9_]+$',
                           description='Silver publication namespace; use silver_v2_prod_<run> in production'),
        'catalog': Param('silver_v2_local', type='string'),
        'warehouse': Param(ICEBERG_WAREHOUSE, type='string'),
        'acceptance_warehouse': Param(ACCEPTANCE_WAREHOUSE, type='string'),
        'write_iceberg': Param(True, type='boolean',
                                description='Publish the Iceberg table to the Ozone S3 warehouse'),
        'representative': Param(False, type='boolean'),
        'batch_size': Param(4, type='integer', minimum=1, maximum=32,
                            description='Sequential Ozone input units per Silver batch'),
        'spark_container': Param(SPARK_MASTER_CONTAINER, type='string'),
    },
    tags=['lakehouse', 'silver', 'ozone', 'iceberg', 'v2'],
) as dag:

    @task(task_id='resolve_batch', retries=0)
    def resolve_batch():
        """Resolve the target Ozone units from params; empty units means "all of the batch"."""
        from lakehouse_transfer.manifest_reader import batch_context, load_batch
        params = get_current_context()['params']
        if not (params['ingest_date'] and params['batch_id']):
            raise ValueError('silver_v2_ozone requires exact ingest_date and batch_id')
        config = TransferConfig.from_profile(params['profile'], ingest_date=params['ingest_date'])
        context = batch_context(config, params)
        units = load_batch(config, context, selected=params['units'] or None)
        ready = [
            {'id': u['id'], 'source': u['source'], 'category': u['category'],
             'ingest_date': u['ingest_date'], 'batch_id': u['batch_id'],
             'remote_prefix': u['remote_prefix']}
            for u in units
        ]
        if not ready:
            raise ValueError('No successful transfer units in this batch; nothing to process')
        return ready

    @task(task_id='verify_ozone_committed', retries=0)
    def verify_ozone_committed(units):
        """Guard: every requested prefix must be committed in Ozone before Spark starts."""
        from lakehouse_transfer.s3_client import create_client
        params = get_current_context()['params']
        config = TransferConfig.from_profile(params['profile'], ingest_date=params['ingest_date'])
        client = create_client(config)
        try:
            missing = []
            for unit in units:
                try:
                    ozone_unit_committed(client, config.bucket, unit['source'], unit['ingest_date'],
                                         unit['batch_id'], unit['category'])
                except SilverOzoneNotReady as error:
                    missing.append(str(error))
            if missing:
                raise ValueError('Ozone unit(s) not committed yet: ' + '; '.join(missing))
        finally:
            client.close()
        return units

    @task(task_id='run_silver_ozone_spark',
          execution_timeout=timedelta(hours=CONFIG.task_timeout_hours))
    def run_silver_ozone_spark(units):
        """Run the Silver v2 Ozone branch in the local Spark O3FS container."""
        from local_spark import run_spark_submit
        params = get_current_context()['params']
        config = TransferConfig.from_profile(params['profile'], ingest_date=params['ingest_date'])
        credentials = ozone_credentials_for(config)
        warehouse = params['warehouse']
        if params['profile'] == 'acceptance_qualityfix':
            warehouse = params['acceptance_warehouse']
        output_root = f'{SPARK_OUTPUT_ROOT}/{params["namespace"]}_{params["batch_id"]}'
        argv, _env = build_spark_submit_command(
            master_container=params['spark_container'],
            repo_path=SPARK_REPO_PATH,
            output_root=output_root,
            warehouse=warehouse,
            catalog=params['catalog'],
            namespace=params['namespace'],
            ozone_endpoint=credentials['endpoint'],
            access_key_id=credentials['access_key_id'],
            secret_access_key=credentials['secret_access_key'],
            bucket=credentials['bucket'],
            write_iceberg=params['write_iceberg'],
            representative=params['representative'],
            batch_size=params['batch_size'],
            ingest_date=params['ingest_date'],
            batch_id=params['batch_id'],
            allowed_units=[{'source': u['source'], 'category': u['category']}
                          for u in units],
        )
        LOGGER.info('SILVER_V2_OZONE spark-submit (local): %s', command_string(argv))
        exit_code, stdout, stderr = run_spark_submit(argv)
        if exit_code != 0:
            LOGGER.error('SILVER_V2_OZONE spark-submit failed rc=%s stdout_tail=%s stderr=%s',
                         exit_code, stdout[-6000:], stderr[-6000:])
            raise RuntimeError(f'Spark Silver v2 Ozone run failed with exit code {exit_code}')
        summary = {}
        for line in reversed(stdout.splitlines()):
            if line.startswith('{') and 'status' in line:
                summary = json.loads(line)
                break
        return {'units': len(units), 'exit_code': exit_code, 'spark_summary': summary}

    units = resolve_batch()
    verified = verify_ozone_committed(units)
    result = run_silver_ozone_spark(verified)
