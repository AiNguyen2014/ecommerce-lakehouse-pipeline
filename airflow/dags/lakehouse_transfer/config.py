"""One runtime configuration surface; reading configuration never touches storage."""
from dataclasses import dataclass, replace
from datetime import date
import os
from pathlib import Path


@dataclass(frozen=True)
class TransferConfig:
    data_root: Path = Path('/opt/airflow/data')
    processed_root: Path = Path('/opt/airflow/data/processed')
    state_path: Path = Path('/opt/airflow/data/state/transfer/transfer.sqlite3')
    bucket: str = 'lakehouse-bronze'
    connection_id: str = 'ozone_s3'
    pool: str = 'ozone_transfer'
    multipart_bytes: int = 8 * 1024 * 1024
    lookback_days: int = 14
    reconcile_limit: int = 512
    raw_days: int = 7
    processed_days: int = 14
    task_timeout_hours: int = 3
    connect_timeout: int = 30
    read_timeout: int = 180
    window_start: str = '19:00'
    window_end: str = '23:00'
    latest_start: str = '23:00'
    check_interval_minutes: int = 15
    probe_connect_timeout: int = 8
    probe_read_timeout: int = 8
    dispatch_limit: int = 16
    max_active_runs: int = 1
    excluded_ingest_dates: tuple[str, ...] = ('2026-11-11',)

    def __post_init__(self):
        if self.bucket == 'warehouse' or not self.bucket:
            raise ValueError('Landing bucket must not be warehouse')
        from datetime import time
        for value in (self.window_start, self.window_end, self.latest_start):
            if time.fromisoformat(value).strftime('%H:%M') != value:
                raise ValueError('Transfer window times must be HH:MM')
        if not (self.window_start < self.latest_start <= self.window_end):
            raise ValueError('Require window_start < latest_start <= window_end (same Vietnam day)')
        if self.check_interval_minutes not in (1, 2, 3, 4, 5, 6, 10, 12, 15, 20, 30):
            raise ValueError('Readiness interval must divide an hour')
        if min(self.probe_connect_timeout, self.probe_read_timeout, self.dispatch_limit, self.max_active_runs) < 1:
            raise ValueError('Probe/dispatch settings must be positive')
        for name in ('lookback_days', 'reconcile_limit', 'raw_days', 'processed_days', 'task_timeout_hours', 'connect_timeout', 'read_timeout'):
            if getattr(self, name) < 1:
                raise ValueError(f'{name} must be positive')
        if self.multipart_bytes < 5 * 1024 * 1024:
            raise ValueError('Multipart chunks must be at least 5 MiB')
        for value in self.excluded_ingest_dates:
            if date.fromisoformat(value).isoformat() != value:
                raise ValueError('Excluded ingest dates must use YYYY-MM-DD')
        if (self.state_path.resolve().is_relative_to((self.data_root / 'raw').resolve()) or
                self.state_path.resolve().is_relative_to(self.processed_root.resolve())):
            raise ValueError('Transfer control state must be outside retained datasets')

    def is_excluded_ingest_date(self, ingest_date: str) -> bool:
        return ingest_date in self.excluded_ingest_dates

    def ensure_ingest_date_allowed(self, ingest_date: str) -> None:
        if self.is_excluded_ingest_date(ingest_date):
            raise ValueError(f'Ingest date is excluded from transfer migration: {ingest_date}')

    @classmethod
    def from_profile(cls, profile: str, *, data_root: Path | None = None, ingest_date: str | None = None):
        """Build an explicit, fail-closed runtime profile.

        Profiles select storage boundaries; credentials remain in Airflow connections.
        """
        if profile == 'production':
            config = cls.from_env()
            if config.bucket != 'lakehouse-bronze' or config.connection_id != 'ozone_s3':
                raise ValueError('production profile requires lakehouse-bronze + ozone_s3')
            return config
        if profile == 'acceptance_qualityfix':
            root = data_root or Path('/opt/airflow/data/acceptance')
            if not ingest_date:
                raise ValueError('acceptance_qualityfix requires ingest_date')
            processed = root / 'processed' / ingest_date.replace('-', '')
            return replace(cls.from_env(),
                           data_root=root,
                           processed_root=processed,
                           state_path=root / 'state/transfer/acceptance_qualityfix.sqlite3',
                           bucket='lakehouse-bronze-acceptance-qualityfix-20261208',
                           connection_id='ozone_s3_acceptance')
        raise ValueError(f'Unknown lakehouse profile: {profile}')

    @classmethod
    def from_env(cls):
        data = Path(os.getenv('LAKEHOUSE_DATA_ROOT', '/opt/airflow/data'))
        excluded = os.getenv('LAKEHOUSE_TRANSFER_EXCLUDED_INGEST_DATES', '2026-11-11')
        excluded_dates = tuple(sorted({value.strip() for value in excluded.split(',') if value.strip()}))
        return cls(data_root=data,
                   processed_root=Path(os.getenv('LAKEHOUSE_OUTPUT_ROOT', str(data / 'processed'))),
                   state_path=Path(os.getenv('LAKEHOUSE_TRANSFER_STATE_DB', str(data / 'state/transfer/transfer.sqlite3'))),
                   bucket=os.getenv('LAKEHOUSE_TRANSFER_BUCKET', 'lakehouse-bronze'),
                   connection_id=os.getenv('LAKEHOUSE_TRANSFER_CONNECTION', 'ozone_s3'),
                   pool=os.getenv('LAKEHOUSE_TRANSFER_POOL', 'ozone_transfer'),
                   multipart_bytes=int(os.getenv('LAKEHOUSE_TRANSFER_MULTIPART_MIB', '8')) * 1024 * 1024,
                   lookback_days=int(os.getenv('LAKEHOUSE_TRANSFER_LOOKBACK_DAYS', '14')),
                   reconcile_limit=int(os.getenv('LAKEHOUSE_TRANSFER_RECONCILE_LIMIT', '512')),
                   raw_days=int(os.getenv('LAKEHOUSE_RAW_RETENTION_DAYS', '7')),
                   processed_days=int(os.getenv('LAKEHOUSE_PROCESSED_RETENTION_DAYS', '14')),
                   task_timeout_hours=int(os.getenv('LAKEHOUSE_TRANSFER_TIMEOUT_HOURS', '3')),
                   connect_timeout=int(os.getenv('LAKEHOUSE_TRANSFER_CONNECT_TIMEOUT', '30')),
                   read_timeout=int(os.getenv('LAKEHOUSE_TRANSFER_READ_TIMEOUT', '180')),
                   window_start=os.getenv('OZONE_TRANSFER_WINDOW_START', '19:00'),
                   window_end=os.getenv('OZONE_TRANSFER_WINDOW_END', '23:00'),
                   latest_start=os.getenv('OZONE_TRANSFER_LATEST_START') or os.getenv('OZONE_TRANSFER_WINDOW_END', '23:00'),
                   check_interval_minutes=int(os.getenv('OZONE_READINESS_CHECK_INTERVAL_MINUTES', '15')),
                   probe_connect_timeout=int(os.getenv('OZONE_READINESS_CONNECT_TIMEOUT', '3')),
                   probe_read_timeout=int(os.getenv('OZONE_READINESS_READ_TIMEOUT', '3')),
                   dispatch_limit=int(os.getenv('OZONE_DISPATCH_BATCH_LIMIT', '16')),
                   max_active_runs=int(os.getenv('OZONE_TRANSFER_MAX_ACTIVE_RUNS', '1')),
                   excluded_ingest_dates=excluded_dates or ('2026-11-11',))
