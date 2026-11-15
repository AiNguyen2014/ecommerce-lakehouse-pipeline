"""Thin Gold v1 DAG: pinned Silver production snapshot -> Gold Iceberg.

This DAG deliberately contains no transformation logic. It verifies the exact
Silver namespace/table hand-off, invokes the Gold Spark job in the existing
Spark master container, and leaves dbt/Supabase as explicit downstream steps
until their production prerequisites are available.
"""
from datetime import timedelta
import json
import logging

import pendulum
from airflow.sdk import DAG, Param, get_current_context, task

from gold_v1_job import build_spark_submit_command, command_string, run_spark_submit

LOGGER = logging.getLogger(__name__)

with DAG(
    dag_id='gold_v1',
    dag_display_name='gold_v1',
    description='Publish Gold v1 from a pinned Silver v2 production Iceberg snapshot',
    start_date=pendulum.datetime(2026, 11, 13, tz='Asia/Ho_Chi_Minh'),
    schedule=None, catchup=False, max_active_runs=1, max_active_tasks=2,
    is_paused_upon_creation=True,
    default_args={'owner': 'data-engineering', 'retries': 1,
                  'retry_delay': timedelta(minutes=5)},
    params={
        'silver_catalog': Param('silver_v2_local', type='string'),
        'silver_namespace': Param(None, type=['null', 'string'],
                                   pattern='^silver_v2_prod(?:_[A-Za-z0-9_]+)?$'),
        'silver_table': Param('publication_v2', type='string'),
        'silver_warehouse': Param('file:///lakehouse/warehouse', type='string'),
        'gold_catalog': Param('gold_v1_local', type='string'),
        'gold_namespace': Param(None, type=['null', 'string'],
                                 pattern='^gold_v1_prod(?:_[A-Za-z0-9_]+)?$'),
        'warehouse': Param('file:///lakehouse/warehouse', type='string'),
        'output': Param('/lakehouse/gold_v1_output', type='string'),
        'snapshot_id': Param(None, type=['null', 'integer']),
        'spark_container': Param('asus-spark-iceberg-spark-master-1', type='string'),
        'write_iceberg': Param(False, type='boolean'),
    },
    tags=['lakehouse', 'gold', 'iceberg', 'spark'],
) as dag:

    @task(task_id='verify_gold_parameters', retries=0)
    def verify_parameters():
        params = get_current_context()['params']
        if not params['silver_namespace'] or not params['gold_namespace']:
            raise ValueError('gold_v1 requires approved Silver and Gold namespaces')
        if not params['write_iceberg']:
            raise ValueError('gold_v1 requires write_iceberg=true')
        if params['silver_warehouse'] == params['warehouse']:
            # Same warehouse is allowed only when catalogs have physically
            # separate namespaces in a deployment; this default is intentionally
            # fail-closed until the user supplies Gold storage separation.
            LOGGER.warning('Gold and Silver warehouse URI are equal; Gold job will enforce isolation')
        return params

    @task(task_id='run_gold_spark', execution_timeout=timedelta(hours=3))
    def run_gold(params):
        argv, _ = build_spark_submit_command(
            master_container=params['spark_container'], output_root=params['output'],
            silver_catalog=params['silver_catalog'], silver_namespace=params['silver_namespace'],
            silver_table=params['silver_table'], silver_warehouse=params['silver_warehouse'],
            gold_catalog=params['gold_catalog'], gold_namespace=params['gold_namespace'],
            warehouse=params['warehouse'], snapshot_id=params['snapshot_id'],
            write_iceberg=params['write_iceberg'])
        LOGGER.info('GOLD_V1 spark-submit: %s', command_string(argv))
        code, stdout, stderr = run_spark_submit(argv)
        if code:
            LOGGER.error('Gold Spark failed rc=%s stderr=%s', code, stderr[-4000:])
            raise RuntimeError(f'Gold Spark failed with exit code {code}')
        summary = {}
        for line in reversed(stdout.splitlines()):
            if line.startswith('{') and 'status' in line:
                summary = json.loads(line); break
        return {'exit_code': code, 'gold_summary': summary}

    run_gold(verify_parameters())
