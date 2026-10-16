"""One storage root for CLI and Airflow; legacy callers remain explicit."""
from pathlib import Path


def source_paths(source, args, code_root):
    data_root = getattr(args, 'data_root', None)
    if data_root is None:
        root = Path(code_root)
        return dict(raw=root / 'data/raw', processed=root / 'data/processed',
                    logs=root / 'logs', ownership=root / '.runtime/airflow',
                    incremental=root / '.runtime/incremental')
    root = Path(data_root)
    return dict(raw=root / 'raw' / source, processed=root / 'processed' / source,
                logs=root / 'logs/crawlers' / source,
                ownership=root / 'state/orchestration' / source,
                incremental=root / 'state/incremental')
