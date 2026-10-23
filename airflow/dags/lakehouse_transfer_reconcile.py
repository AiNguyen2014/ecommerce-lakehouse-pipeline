"""Short evening readiness/dispatch runs; offline results never map categories."""
from datetime import timedelta
import pendulum
from airflow.sdk import DAG, Param, get_current_context, task
from airflow.providers.standard.operators.trigger_dagrun import TriggerDagRunOperator
from lakehouse_transfer.config import TransferConfig
from lakehouse_transfer.window import dispatcher_schedule

CONFIG = TransferConfig.from_env()

with DAG(
    dag_id='lakehouse_transfer_reconcile', schedule=dispatcher_schedule(CONFIG),
    start_date=pendulum.datetime(2026, 10, 17, tz='Asia/Ho_Chi_Minh'),
    catchup=False, max_active_runs=1, max_active_tasks=1, is_paused_upon_creation=True,
    default_args={'owner': 'data-engineering', 'retries': 0},
    params={'dry_run': Param(False, type='boolean'),
            'audit_committed': Param(False, type='boolean', description='Deprecated; use exact main-DAG replay for committed audits')},
    tags=['lakehouse', 'transfer', 'dispatcher', 'v2'],
) as dag:
    @task(task_id='dispatch_pending_batches', execution_timeout=timedelta(minutes=3))
    def dispatch_pending_batches():
        from lakehouse_transfer.dispatcher import dispatch
        context = get_current_context()
        if context['params']['audit_committed']:
            raise ValueError('Committed audits require an exact lakehouse_transfer_batch replay')
        return dispatch(TransferConfig.from_env(), context['ti'], recover=True, preview=context['params']['dry_run'])

    requests = dispatch_pending_batches()
    triggered = TriggerDagRunOperator.partial(
        task_id='trigger_transfer', trigger_dag_id='lakehouse_transfer_batch',
        reset_dag_run=False, wait_for_completion=False, skip_when_already_exists=True,
        fail_when_dag_is_paused=False, retries=1, retry_delay=timedelta(minutes=1),
    ).expand_kwargs(requests)

    @task(task_id='dispatch_summary', trigger_rule='all_done', retries=0)
    def dispatch_summary():
        import logging
        from lakehouse_transfer.dispatch_store import DispatchStore
        from lakehouse_transfer.dispatcher import note_triggered
        context = get_current_context()
        if context['ti'].xcom_pull(task_ids='dispatch_pending_batches'):
            note_triggered(TransferConfig.from_env(), context['ti'])
        result = DispatchStore(TransferConfig.from_env()).backlog()
        if result['last_dispatch_decision'] == 'OZONE_OFFLINE':
            result['status'] = 'DEFERRED_OFFLINE'
        logging.info('TRANSFER_DISPATCH backlog=%s', result)
        return result

    summary = dispatch_summary()
    triggered >> summary

    @task(task_id='dispatch_complete', retries=0)
    def dispatch_complete(summary):
        return summary

    complete = dispatch_complete(summary)
    # Never hide a permanent readiness or trigger API error behind all_done summary.
    [requests, triggered] >> complete
