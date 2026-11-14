"""Vietnam wall-clock policy. No waiting sensors or sleeping workers."""
from datetime import datetime, timezone
from zoneinfo import ZoneInfo

MANUAL_RUN_PREFIX = 'manual__'


def is_manual_run(run_id) -> bool:
    """Operator-triggered runs are exempt from the nightly transfer window."""
    return isinstance(run_id, str) and run_id.startswith(MANUAL_RUN_PREFIX)


def allows_start(config, now=None) -> bool:
    now = now or datetime.now(timezone.utc)
    if now.tzinfo is None:
        raise ValueError('Transfer policy requires a timezone-aware timestamp')
    clock = now.astimezone(ZoneInfo('Asia/Ho_Chi_Minh')).strftime('%H:%M')
    return config.window_start <= clock < config.latest_start


def dispatcher_schedule(config) -> str:
    # Include both boundary hours; runtime policy handles partial-hour windows.
    start = int(config.window_start[:2])
    end = int(config.window_end[:2]) - (1 if config.window_end.endswith(':00') else 0)
    return f'*/{config.check_interval_minutes} {start}-{end} * * *'
