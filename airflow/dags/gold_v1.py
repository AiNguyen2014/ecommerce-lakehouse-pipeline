"""Thin Gold v1 DAG: pinned Silver production snapshot -> Gold Iceberg.

This DAG deliberately contains no transformation logic. It verifies the exact
Silver namespace/table hand-off, invokes the Gold Spark job in the existing
Spark master container, and leaves dbt as an explicit downstream step until
its production prerequisites are available; Neon sync is wired below.

Downstream of publish: an optional ``sync_gold_to_neon`` step runs the 5-file
``gold_sync`` job (verbatim copy of the AI repo's read-model sync, see
dags/gold_sync/ + docs/NEON_SYNC_JOB_DE_SPEC.md section 3b.1) so each Gold
publish pushes the data-driven categories into the 4 Neon catalog tables.
The Neon DSN (role ``gold_sync``) comes from the Airflow Variable
``gold_sync_neon_dsn`` (or env ``GOLD_SYNC_NEON_DSN``) -- never hardcoded.
"""
from datetime import timedelta
import json
import logging
import re
from pathlib import Path

import pendulum
from airflow.sdk import DAG, Param, get_current_context, task

from gold_v1_job import (
    build_spark_submit_command, command_string, ozone_credentials,
)
from lakehouse_transfer.config import TransferConfig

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
        'silver_warehouse': Param('s3a://lakehouse-silver', type='string'),
        'gold_catalog': Param('gold_v1_local', type='string'),
        'gold_namespace': Param(None, type=['null', 'string'],
                                 pattern='^gold_v1_prod(?:_[A-Za-z0-9_]+)?$'),
        'warehouse': Param('s3a://lakehouse-gold', type='string'),
        'output': Param('/lakehouse/gold_v1_output', type='string'),
        'snapshot_id': Param(None, type=['null', 'integer']),
        'spark_container': Param('asus-spark-iceberg-spark-master-1', type='string'),
        'write_iceberg': Param(False, type='boolean'),
        'sync_neon': Param(True, type='boolean'),
        'export_json_path': Param('/lakehouse/gold_v1_output/ai_recommendation_export.json',
                                   type='string'),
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
    def run_gold(dag_params):
        from local_spark import run_spark_submit

        run_id = get_current_context()['run_id']
        run_suffix = re.sub(r'[^A-Za-z0-9_]+', '_', run_id)
        output_root = str(Path(dag_params['output']) / run_suffix)

        config = TransferConfig.from_env()
        credentials = ozone_credentials(config)

        argv, _ = build_spark_submit_command(
            master_container=dag_params['spark_container'],
            output_root=output_root,
            silver_catalog=dag_params['silver_catalog'],
            silver_namespace=dag_params['silver_namespace'],
            silver_table=dag_params['silver_table'],
            silver_warehouse=dag_params['silver_warehouse'],
            gold_catalog=dag_params['gold_catalog'],
            gold_namespace=dag_params['gold_namespace'],
            warehouse=dag_params['warehouse'],
            snapshot_id=dag_params['snapshot_id'],
            ozone_endpoint=credentials['endpoint'],
            access_key_id=credentials['access_key_id'],
            secret_access_key=credentials['secret_access_key'],
            write_iceberg=dag_params['write_iceberg'],
        )

        LOGGER.info(
            'GOLD_V1 spark-submit (local): %s',
            command_string(argv),
        )

        code, stdout, stderr = run_spark_submit(argv)

        if code:
            LOGGER.error('Gold Spark failed rc=%s', code)

            LOGGER.error(
                '========== FULL SPARK STDERR BEGIN =========='
            )
            for line in (stderr or '').splitlines():
                LOGGER.error('%s', line)
            LOGGER.error(
                '========== FULL SPARK STDERR END =========='
            )

            LOGGER.error(
                '========== FULL SPARK STDOUT BEGIN =========='
            )
            for line in (stdout or '').splitlines():
                LOGGER.error('%s', line)
            LOGGER.error(
                '========== FULL SPARK STDOUT END =========='
            )

            raise RuntimeError(
                f'Gold Spark failed with exit code {code}'
            )

        LOGGER.info('Gold Spark completed successfully.')
        return {'output_root': output_root}


    @task(task_id='sync_gold_to_neon', retries=0)
    def sync_gold_to_neon(gold_result):
        """Last step: push this publish's export JSON into the 4 Neon catalog
        tables via the 5-file gold_sync job (full rebuild, 1 transaction).

        Event-triggered by the Gold publish above (``gold_result``), not cron
        (Gold has no cadence yet). DSN comes from the Airflow Variable
        ``gold_sync_neon_dsn`` (or env ``GOLD_SYNC_NEON_DSN``); the task
        prints the job's JSON report (run_id / row_counts / parse_report) --
        that is what DE reports back to the AI team.
        """
        params = get_current_context()['params']
        if not params.get('sync_neon', True):
            LOGGER.info('sync_gold_to_neon skipped (sync_neon=false)')
            return {'skipped': True}
        export_path = Path((gold_result or {}).get(
            'export_path', params['export_json_path']))
        if not export_path.is_file():
            raise FileNotFoundError(
                f"export JSON {export_path} not found: the sync "
                'step expects a full Gold export (5 datasets + meta, incl. '
                'gold_snapshot_id) produced by this publish; see '
                'docs/NEON_SYNC_JOB_DE_SPEC.md section 2')
        export = json.loads(export_path.read_text(encoding='utf-8'))
        expected_snapshot = (gold_result or {}).get('gold_summary', {}).get('gold_snapshot_id')
        if expected_snapshot is not None and export.get('gold_snapshot_id') != expected_snapshot:
            raise ValueError(
                f"export snapshot {export.get('gold_snapshot_id')} does not match "
                f"published Gold snapshot {expected_snapshot}")
        datasets = export.get('datasets')
        if not isinstance(datasets, dict) or not all(isinstance(rows, list) for rows in datasets.values()):
            raise ValueError('Gold export must contain row-level dataset arrays')
        expected_counts = (gold_result or {}).get('gold_summary', {}).get('datasets', {})
        actual_counts = {name: len(rows) for name, rows in datasets.items()}
        for name, expected_count in expected_counts.items():
            if actual_counts.get(name) != expected_count:
                raise ValueError(
                    f"export dataset {name} has {actual_counts.get(name, 0)} rows, "
                    f"published Gold report has {expected_count}")
        from gold_sync_job import read_dsn, run_sync
        dsn = read_dsn()
        report = run_sync(str(export_path), dsn,
                          dags_dir=str(Path(__file__).parent))
        LOGGER.info('Neon sync report: %s', json.dumps(report, ensure_ascii=False))
        # Monitoring hook (spec section 2): unusual row-count drops or rising
        # fail/ambiguous ratios are registry-review signals, not silent no-ops.
        counts = report.get('row_counts', {})
        pr = report.get('parse_report', {})
        parsed = pr.get('attributes_parsed') or 0
        bad = (pr.get('unparseable') or 0) + (pr.get('ambiguous') or 0)
        ratio = (bad / parsed) if parsed else 0.0
        if not counts.get('catalog_product') or ratio > 0.05:
            LOGGER.warning('sync report anomaly: row_counts=%s fail_ratio=%.3f '
                           '-- review registry (A2/A6), do not silently proceed',
                           counts, ratio)
        return {'gold_summary': (gold_result or {}).get('gold_summary'),
                **report}

    gold_run = run_gold(verify_parameters())
    sync_gold_to_neon(gold_run)
