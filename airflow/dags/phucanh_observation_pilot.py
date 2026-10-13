"""Three finite observations for the approved 2026-10-13 UI pilot cohort."""
from datetime import timedelta
import pendulum
from airflow.sdk import DAG, get_current_context, task
from airflow.timetables.events import EventsTimetable

from crawler_orchestration import Settings, stream_process

PROFILE = 'ui_20261013_airflow'
BASELINE_AT = 1791887141.2482786
EVENTS = [pendulum.from_timestamp(BASELINE_AT + hours * 3600, tz='UTC') for hours in (24, 48, 72)]

with DAG(
    dag_id='phucanh_observation_pilot_20261013',
    description='Fixed three laptop IDs; read-only audit at +24/+48/+72h; finite schedule',
    schedule=EventsTimetable(EVENTS, restrict_to_events=True, description='Phuc Anh UI pilot +24/+48/+72h'),
    start_date=EVENTS[0],
    end_date=EVENTS[-1],
    catchup=True,
    max_active_runs=1,
    max_active_tasks=1,
    is_paused_upon_creation=True,
    default_args={'owner': 'data-engineering', 'retries': 0},
    tags=['lakehouse', 'research', 'phucanh'],
) as dag:

    @task(task_id='observe_cohort', pool='crawler_serial', priority_weight=1000,
          execution_timeout=timedelta(minutes=7))
    def observe_cohort():
        context = get_current_context()
        event = context['data_interval_end'].timestamp()
        hours = next((h for h in (24, 48, 72) if abs(event - BASELINE_AT - h * 3600) < .001), None)
        if hours is None:
            raise ValueError('Only the approved three observation dates may execute')
        settings = Settings.from_env()
        root = settings.output_root.parent / 'observations' / PROFILE
        command = [settings.python_executable, '-B', '-m', 'src.observation',
                   '--baseline', str(root / 'baseline.json'), '--output-root', str(root / 'samples'),
                   '--hours', str(hours)]
        summary = stream_process(command, settings.crawler_root / 'phucanh', timeout=300)
        if summary.get('status') != 'success':
            raise RuntimeError('Observation did not report success')
        return summary

    observe_cohort()
