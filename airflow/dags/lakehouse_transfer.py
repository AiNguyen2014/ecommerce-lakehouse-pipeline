"""Manifest-driven, externally triggered category transfers to Ozone V2 Landing."""
from datetime import datetime, timedelta, timezone

import pendulum
from airflow.sdk import DAG, Param, get_current_context, task

from lakehouse_transfer.config import TransferConfig

CONFIG = TransferConfig.from_env()

with DAG(
    dag_id='lakehouse_transfer_batch', dag_display_name='lakehouse_transfer', schedule=None,
    start_date=pendulum.datetime(2026, 10, 17, tz='Asia/Ho_Chi_Minh'),
    catchup=False, max_active_runs=CONFIG.max_active_runs, max_active_tasks=2, is_paused_upon_creation=True,
    default_args={'owner': 'data-engineering', 'retries': 3, 'retry_delay': timedelta(minutes=5)},
    params={
        'ingest_date': Param(None, type=['null', 'string'], format='date'),
        'batch_id': Param(None, type=['null', 'string'], pattern='^[A-Za-z0-9][A-Za-z0-9_-]{0,127}$'),
        'manifest_root': Param(None, type=['null', 'string']),
        'units': Param([], type='array', uniqueItems=True, maxItems=232,
                       items={'type': 'object', 'required': ['source', 'category'], 'additionalProperties': False,
                              'properties': {'source': {'type': 'string'}, 'category': {'type': 'string'}}}),
        'dry_run': Param(False, type='boolean'),
        'force_reupload': Param(False, type='boolean'),
    }, tags=['lakehouse', 'transfer', 'ozone', 'v2'],
) as dag:
    @task(task_id='load_batch_context', retries=0)
    def load_batch_context():
        from lakehouse_transfer.manifest_reader import batch_context
        context = batch_context(TransferConfig.from_env(), get_current_context()['params'])
        return context | {'started_at_utc': datetime.now(timezone.utc).isoformat()}

    @task(task_id='build_transfer_units', retries=0)
    def build_transfer_units(context):
        from lakehouse_transfer.dispatcher import batch_ready
        from lakehouse_transfer.readiness import ReadinessConfigurationError
        from airflow.sdk.exceptions import AirflowFailException
        from lakehouse_transfer.planner import plan_batch
        ctx = get_current_context()
        config = TransferConfig.from_env()
        try:
            if not batch_ready(config, context, dry_run=ctx['params']['dry_run'], run_id=ctx['run_id']):
                return []
        except ReadinessConfigurationError as error:
            raise AirflowFailException(str(error)) from None
        return plan_batch(config, context, selected=ctx['params']['units'])

    @task(task_id='persist_or_update_ledger')
    def persist_or_update_ledger(units):
        from lakehouse_transfer.orchestration import persist_units
        return persist_units(TransferConfig.from_env(), units)

    @task(task_id='transfer_category', pool=CONFIG.pool, pool_slots=1,
          execution_timeout=timedelta(hours=CONFIG.task_timeout_hours),
          map_index_template='{{ task.op_kwargs["ref"]["id"] }}')
    def transfer_category(ref):
        from lakehouse_transfer.orchestration import transfer_ref
        from lakehouse_transfer.readiness import ReadinessConfigurationError
        from airflow.sdk.exceptions import AirflowFailException
        context = get_current_context()
        try:
            return transfer_ref(TransferConfig.from_env(), ref, run_id=context['run_id'],
                                attempt=context['ti'].try_number, dry_run=context['params']['dry_run'],
                                force=context['params']['force_reupload'])
        except ReadinessConfigurationError as error:
            raise AirflowFailException(str(error)) from None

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
    refs = persist_or_update_ledger(build_transfer_units(context))
    transferred = transfer_category.expand(ref=refs)
    summary = transfer_summary(refs, context)
    transferred >> summary
    complete = transfer_complete(summary)
    transferred >> complete  # An all_done summary must never mask failed mapped transfers.
