"""One enabled source/category per serial, marker-verified Airflow task."""
from datetime import timedelta
import logging

import pendulum
from airflow.sdk import DAG, Param, get_current_context, task
from airflow.sdk.exceptions import AirflowSkipException
from airflow.providers.standard.operators.trigger_dagrun import TriggerDagRunOperator

from crawler_orchestration import Settings, build_plan, discover
from crawler_batch import VIETNAM_SOURCES, daily_units, initialize_batch, execute_unit, finalize_batch, read_ingest_manifest

VN_TZ = pendulum.timezone('Asia/Ho_Chi_Minh')

with DAG(
    dag_id='lakehouse_crawlers_daily_batch',
    dag_display_name='lakehouse_crawler',
    description='Vietnam categories every three days; serial crawlers and verified input manifests',
    start_date=pendulum.datetime(2026, 10, 18, 9, 0, tz=VN_TZ),
    schedule=timedelta(days=3),  # 09:00 Asia/Ho_Chi_Minh; current pause state is managed in UI.
    catchup=False,
    max_active_runs=1,
    max_active_tasks=1,
    is_paused_upon_creation=True,
    default_args={'owner': 'data-engineering', 'retries': 0},
    params={
        'units': Param([], description='Optional: leave blank, null or [] to select ALL enabled categories of the six Vietnam sources; fill for a manual subset',
                       type=['null', 'array'], minItems=0, maxItems=232,
                       items={'type': 'object', 'required': ['source', 'category'],
                              'additionalProperties': False,
                              'properties': {'source': {'type': 'string', 'enum': list(VIETNAM_SOURCES)}, 'category': {'type': 'string'}}}),
        'enable_scheduled': Param(True, type='boolean', description='Enable only after rollout approval'),
        'mode': Param('full', type='string', enum=['full', 'incremental'],
                      description='Incremental currently supports only phucanh/laptop; full remains the default'),
        'state_profile': Param('default', type='string', pattern='^[a-z0-9][a-z0-9_-]{0,63}$',
                               description='Keep the same profile across incremental runs; a new profile starts a baseline'),
        'detail_refresh_hours': Param(168, type='integer', minimum=1, maximum=8760),
        'crawl_scope': Param('catalog', type='string', enum=['catalog','bounded'],
                             description='catalog reads all pages/products until verified end; bounded uses the caps below'),
        'unit_timeout_minutes': Param(180, type='integer', minimum=10, maximum=720,
                                      description='Catalog deadline per category; failed units can retry using saved raw'),
        'max_pages': Param(1, type='integer', minimum=1, maximum=50),
        'max_products': Param(30, type='integer', minimum=1, maximum=200,
                              description='Used only for bounded scope; catalog ignores product/page caps'),
        'memory_mb': Param(512, type='integer', minimum=128, maximum=1500),
        'listing_transport': Param('http', type='string', enum=['http', 'browser'],
                                   description='Catalog uses public HTTP APIs; bounded HTTP currently supports the first page'),
        'min_free_disk_gb': Param(2, type='number', minimum=2),
        'request_timeout': Param(25, type='integer', minimum=1, maximum=60),
        'request_retries': Param(1, type='integer', minimum=0, maximum=3),
        'delay_ms': Param(1500, type='integer', minimum=1000, maximum=10000),
        'min_records': Param(0, type='integer', minimum=0, maximum=200,
                             description='Minimum snapshot rows; incremental accepts a verified empty delta'),
    },
    tags=['lakehouse', 'crawlers', 'batch'],
) as dag:

    @task(task_id='preflight', execution_timeout=timedelta(minutes=5), pool='crawler_serial')
    def prepare_units():
        context = get_current_context()
        run = context['dag_run']
        if run.run_type != 'manual' and not context['params']['enable_scheduled']:
            logging.info('Scheduled crawling is disabled; no crawler units selected')
            return []
        # run_after exists for Airflow 3 manual runs without logical_date.
        timestamp = context.get('logical_date') or run.run_after
        settings = Settings.from_env()
        inventory = discover(settings, sources=VIETNAM_SOURCES)
        params = dict(context['params'])
        if not params['units']:
            params['units'] = daily_units(inventory)
        jobs = build_plan(settings, inventory, params,
                          context['run_id'], timestamp.isoformat())
        # Environment/CLI checks run inside each mapped task, isolating site failures.
        return initialize_batch(settings, jobs)

    @task(task_id='crawl_unit', pool='crawler_serial', pool_slots=1,
          execution_timeout=timedelta(hours=12, minutes=5),
          map_index_template='{{ task.op_kwargs["job"]["source"] }}__{{ task.op_kwargs["job"]["category"] }}')
    def crawl_unit(job):
        settings = Settings.from_env()
        # Retain replay for older runs whose preflight predates manifest publication.
        frozen_jobs = get_current_context()['ti'].xcom_pull(task_ids='preflight', map_indexes=-1)
        initialize_batch(settings, frozen_jobs)
        return execute_unit(settings, job)

    @task(task_id='publish_batch', pool='crawler_serial', trigger_rule='all_done',
          execution_timeout=timedelta(minutes=5))
    def publish_batch(jobs):
        if not jobs:
            raise AirflowSkipException('Scheduled crawling is disabled')
        return finalize_batch(Settings.from_env(), jobs)

    @task(task_id='validate_ingest', pool='crawler_serial', execution_timeout=timedelta(minutes=5))
    def validate_ingest(published):
        settings = Settings.from_env()
        manifest = read_ingest_manifest(published['manifest'], settings.output_root)
        return {'manifest': published['manifest'], 'units': len(manifest['units']),
                'records': sum(x['records'] for x in manifest['units'])}

    jobs = prepare_units()
    crawled = crawl_unit.expand(job=jobs)
    published = publish_batch(jobs)
    crawled >> published
    validated = validate_ingest(published)
    # An all_done collector alone must never mask a failed crawler as DagRun success.
    crawled >> validated

    @task(task_id='prepare_transfer_event', trigger_rule='all_done', pool='crawler_serial', retries=3,
          retry_delay=timedelta(minutes=5), execution_timeout=timedelta(minutes=5))
    def prepare_transfer_event(jobs):
        from lakehouse_transfer.orchestration import crawler_transfer_event
        event = crawler_transfer_event(Settings.from_env(), jobs)
        if event is None:
            raise AirflowSkipException('No finalized successful crawler units to transfer')
        return event

    event = prepare_transfer_event(jobs)
    [crawled, published] >> event
    @task(task_id='dispatch_transfer', retries=0, execution_timeout=timedelta(minutes=2))
    def dispatch_transfer(event):
        from lakehouse_transfer.config import TransferConfig
        from lakehouse_transfer.dispatcher import dispatch
        return dispatch(TransferConfig.from_env(), get_current_context()['ti'], event=event)

    requests = dispatch_transfer(event)
    trigger_transfer = TriggerDagRunOperator.partial(
        task_id='trigger_transfer', trigger_dag_id='lakehouse_transfer_batch',
        wait_for_completion=False, reset_dag_run=False,
        skip_when_already_exists=True, fail_when_dag_is_paused=False,
        retries=1, retry_delay=timedelta(minutes=1),
    ).expand_kwargs(requests)

    @task(task_id='record_transfer_dispatch', retries=0)
    def record_transfer_dispatch():
        from lakehouse_transfer.config import TransferConfig
        from lakehouse_transfer.dispatcher import note_triggered
        note_triggered(TransferConfig.from_env(), get_current_context()['ti'])

    trigger_transfer >> record_transfer_dispatch()
