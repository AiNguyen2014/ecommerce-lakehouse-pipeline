"""Deprecated V1 identifier: deliberately has no publication capability."""
import pendulum
from airflow.sdk import DAG, task
from airflow.sdk.exceptions import AirflowSkipException

with DAG(dag_id='lakehouse_transfer_daily', dag_display_name='lakehouse_transfer_legacy', schedule=None,
         start_date=pendulum.datetime(2026, 10, 17, tz='Asia/Ho_Chi_Minh'),
         catchup=False, is_paused_upon_creation=True, tags=['lakehouse', 'deprecated']) as dag:
    @task(task_id='deprecated', retries=0)
    def deprecated():
        raise AirflowSkipException('V1 retired. Trigger lakehouse_transfer_batch with exact crawler manifest identity.')

    deprecated()
