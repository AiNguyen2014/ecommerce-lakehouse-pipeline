"""Daily batch DAG for the lakehouse source crawlers."""

from __future__ import annotations

import os
import re
import subprocess
import sys
from datetime import timedelta
from pathlib import Path
from typing import Sequence

import pendulum
from airflow import DAG
from airflow.operators.python import PythonOperator


REPOSITORY_ROOT = Path(
    os.getenv("LAKEHOUSE_PIPELINES_ROOT", Path(__file__).resolve().parents[2])
).resolve()


def _python_executable(crawler_root: Path) -> str:
    shared_venv = Path(
        os.getenv("LAKEHOUSE_SHARED_VENV", REPOSITORY_ROOT / ".venv")
    )
    candidates = [
        shared_venv / "Scripts" / "python.exe",
        shared_venv / "bin" / "python",
        crawler_root / ".venv" / "Scripts" / "python.exe",
        crawler_root / ".venv" / "bin" / "python",
        Path(sys.executable),
    ]
    for candidate in candidates:
        if candidate.exists():
            return str(candidate)
    return sys.executable


def run_crawler(
    crawler_name: str,
    module: str,
    crawler_args: Sequence[str],
    batch_date: str,
    run_id: str,
) -> None:
    crawler_root = REPOSITORY_ROOT / "crawlers" / crawler_name
    safe_run_id = re.sub(r"[^A-Za-z0-9_.=-]+", "_", run_id).strip("_")
    command = [
        _python_executable(crawler_root),
        "-m",
        module,
        *crawler_args,
        "--batch-date",
        batch_date,
        "--run-id",
        safe_run_id or "manual_run",
    ]
    environment = os.environ.copy()
    environment["PYTHONUNBUFFERED"] = "1"
    subprocess.run(
        command,
        cwd=crawler_root,
        env=environment,
        check=True,
        timeout=55 * 60,
    )


def _task(
    crawler_name: str,
    module: str,
    crawler_args: Sequence[str],
    task_suffix: str | None = None,
) -> PythonOperator:
    return PythonOperator(
        task_id=f"crawl_{crawler_name}{f'_{task_suffix}' if task_suffix else ''}",
        python_callable=run_crawler,
        op_kwargs={
            "crawler_name": crawler_name,
            "module": module,
            "crawler_args": list(crawler_args),
            "batch_date": "{{ ds }}",
            "run_id": "{{ run_id }}",
        },
        execution_timeout=timedelta(hours=3),
        retries=2,
        retry_delay=timedelta(minutes=15),
    )


with DAG(
    dag_id="lakehouse_crawlers_daily_batch",
    description="Run the CellphoneS, FPT Shop, Phong Vu and eBay batch crawlers",
    start_date=pendulum.datetime(2026, 9, 29, tz="UTC"),
    schedule="0 2 * * *",
    catchup=False,
    max_active_runs=1,
    max_active_tasks=4,
    default_args={
        "owner": "data-engineering",
        "depends_on_past": False,
        "email_on_failure": False,
        "email_on_retry": False,
    },
    tags=["lakehouse", "crawlers", "batch"],
) as dag:
    cellphones_categories = (
        "mobile_devices",
        "tablet",
        "laptop",
        "audio_devices",
        "recording_microphone",
        "tech_toys",
        "camera",
        "accessories",
        "desktop_computers",
        "computer_monitors",
        "printers",
        "televisions",
    )

    cellphones = [
        _task("cellphones", "src.main", [category], category)
        for category in cellphones_categories
    ]
    fptshop = _task("fptshop", "src.main", [])
    phongvu = _task("phongvu", "src.main", [])
    ebay = _task("ebay", "main", [])

    [*cellphones, fptshop, phongvu, ebay]
