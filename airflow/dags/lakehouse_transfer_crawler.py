"""Crawler-produced batch transfers to Ozone, guarded by a per-category prefix lock.

Thin DAG: planning, readiness, ledger and publication all live in the shared
lakehouse_transfer modules; this file only wires them and takes the Ozone
prefix lock so a concurrent transfer run never races on the same committed
prefix. A category whose lock is held elsewhere defers (PREFIX_LOCKED)
instead of writing; an uncertain commit keeps the lock for reconciliation.
"""
from datetime import datetime, timedelta, timezone

import pendulum
from airflow.sdk import DAG, Param, get_current_context, task

from lakehouse_transfer.config import TransferConfig

CONFIG = TransferConfig.from_env()

with DAG(
    dag_id='lakehouse_transfer_crawler',
    dag_display_name='lakehouse_transfer_crawler',
    description='Crawler batch transfers to Ozone under a per-category prefix lock',
    start_date=pendulum.datetime(2026, 11, 11, 0, 0, tz='Asia/Ho_Chi_Minh'),
    schedule=None,
    catchup=False,
    max_active_runs=CONFIG.max_active_runs,
    max_active_tasks=2,
    is_paused_upon_creation=True,
    default_args={'owner': 'data-engineering', 'retries': 1, 'retry_delay': timedelta(minutes=5)},
    params={
        'ingest_date': Param(None, type=['null', 'string'], format='date'),
        'batch_id': Param(None, type=['null', 'string'], pattern='^[A-Za-z0-9][A-Za-z0-9_-]{0,127}$'),
        'manifest_root': Param(None, type=['null', 'string']),
        'units': Param([], type='array', uniqueItems=True, maxItems=232,
                       items={'type': 'object', 'required': ['source', 'category'], 'additionalProperties': False,
                              'properties': {'source': {'type': 'string'}, 'category': {'type': 'string'}}}),
        'dry_run': Param(False, type='boolean'),
        'force_reupload': Param(False, type='boolean'),
    },
    tags=['lakehouse', 'transfer', 'ozone', 'crawler', 'v2'],
) as dag:

    @task(task_id='load_batch_context', retries=0)
    def load_batch_context():
        from lakehouse_transfer.manifest_reader import batch_context
        context = batch_context(TransferConfig.from_env(), get_current_context()['params'])
        return context | {'started_at_utc': datetime.now(timezone.utc).isoformat()}

    @task(task_id='verify_crawler_batch', retries=0)
    def verify_crawler_batch(context):
        """The crawler batch must be finalized (report.json) before its transfer."""
        from pathlib import Path
        from lakehouse_transfer.manifest_reader import read_json, safe_path
        config = TransferConfig.from_env()
        root = safe_path(Path(context['manifest_root']), config.processed_root)
        report = read_json(safe_path(root / 'report.json', config.processed_root))
        if report.get('status') not in ('success', 'partial') or report.get('batch_id') != context['batch_id']:
            raise ValueError('Crawler batch report is not finalized for this batch')
        if report.get('successful_units', 0) < 1:
            raise ValueError('Crawler batch has no successful units to transfer')
        return context | {'crawler_run_id': report.get('run_id')}

    @task(task_id='build_transfer_units', retries=0)
    def build_transfer_units(context):
        from lakehouse_transfer.planner import plan_batch
        return plan_batch(TransferConfig.from_env(), context, selected=get_current_context()['params']['units'])

    @task(task_id='persist_or_update_ledger')
    def persist_or_update_ledger(units):
        from lakehouse_transfer.orchestration import persist_units
        return persist_units(TransferConfig.from_env(), units)

    @task(task_id='transfer_category', pool=CONFIG.pool, pool_slots=1,
          execution_timeout=timedelta(hours=CONFIG.task_timeout_hours),
          map_index_template='{{ task.op_kwargs["ref"]["id"] }}')
    def transfer_category(ref):
        from lakehouse_transfer.ledger import Ledger
        from lakehouse_transfer.orchestration import transfer_ref
        context = get_current_context()
        config = TransferConfig.from_env()
        dry_run = context['params']['dry_run']
        force = context['params']['force_reupload']
        run_id = context['run_id']
        attempt = context['ti'].try_number
        if dry_run:
            return transfer_ref(config, ref, run_id=run_id, attempt=attempt, dry_run=True, force=force)
        # Per-category Ozone prefix lock: a concurrent transfer run holding the
        # lock defers this category instead of racing on the committed prefix.
        from lakehouse_transfer.prefix_lock import PrefixLocked, prefix_lock
        from lakehouse_transfer.s3_client import create_client
        row = Ledger(config.state_path).get(ref['id'])
        if row is None:
            raise ValueError('Transfer unit is absent from persistent ledger')
        client = create_client(config)
        try:
            try:
                with prefix_lock(client, config, row['remote_prefix'], owner=f'{run_id}/try{attempt}'):
                    return transfer_ref(config, ref, run_id=run_id, attempt=attempt,
                                        dry_run=False, force=force)
            except PrefixLocked:
                return {'id': ref['id'], 'status': 'deferred', 'reason': 'PREFIX_LOCKED',
                         'planned_bytes': row['local_size_bytes'], 'uploaded_bytes': 0,
                         'duration_seconds': 0}
        finally:
            client.close()

    @task(task_id='transfer_summary', trigger_rule='all_done', retries=0)
    def transfer_summary(refs, batch):
        from lakehouse_transfer.orchestration import summarize
        ti = get_current_context()['ti']
        results = [ti.xcom_pull(task_ids='transfer_category', map_indexes=index) for index in range(len(refs))]
        return summarize(TransferConfig.from_env(), refs, results, batch['started_at_utc'])

    @task(task_id='transfer_complete', retries=0)
    def transfer_complete(summary):
        return summary

    context = load_batch_context()
    verified = verify_crawler_batch(context)
    refs = persist_or_update_ledger(build_transfer_units(verified))
    transferred = transfer_category.expand(ref=refs)
    summary = transfer_summary(refs, context)
    transferred >> summary
    complete = transfer_complete(summary)
    transferred >> complete  # An all_done summary must never mask failed mapped transfers.
