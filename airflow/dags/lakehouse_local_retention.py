"""Remote-verified local retention, dry-run by default; never deletes Ozone objects."""
from datetime import timedelta
import pendulum
from airflow.sdk import DAG, Param, get_current_context, task

with DAG(
    dag_id='lakehouse_local_retention', schedule='0 7 * * *',
    start_date=pendulum.datetime(2026, 10, 17, tz='Asia/Ho_Chi_Minh'),
    catchup=False, max_active_runs=1, max_active_tasks=1, is_paused_upon_creation=True,
    params={'dry_run': Param(True, type='boolean')}, tags=['lakehouse', 'retention', 'v2'],
) as dag:
    @task(task_id='retain_local', pool='crawler_serial', retries=0,
          execution_timeout=timedelta(hours=2))
    def retain_local():
        from lakehouse_transfer.config import TransferConfig
        from lakehouse_transfer.retention import retain_local as run_retention
        from lakehouse_transfer.s3_client import create_client
        from lakehouse_transfer.s3_client import safe_error_label
        from airflow.sdk.exceptions import AirflowException
        config = TransferConfig.from_env()
        client = None
        try:
            client = create_client(config)
            return run_retention(client, config, dry_run=get_current_context()['params']['dry_run'])
        except Exception as error:
            raise AirflowException(f'Retention failed safely: {safe_error_label(error)}') from None
        finally:
            if client is not None:
                client.close()

    retain_local()
