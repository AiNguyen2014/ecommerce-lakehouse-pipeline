"""Exact local deletion only after remote commit verification; no Ozone deletion."""
from contextlib import ExitStack
from datetime import datetime, timedelta, timezone
from itertools import chain
import json
import logging
from pathlib import Path
import shutil

from lakehouse_transfer.ledger import Ledger
from lakehouse_transfer.manifest_reader import check_local, hash_file, read_json, safe_path
from lakehouse_transfer.publisher import verify_commit
from lakehouse_transfer.s3_client import safe_error_label

LOGGER = logging.getLogger(__name__)


def _age(unit: dict) -> datetime:
    return max(datetime.fromisoformat(unit['crawler_completed_at_utc']),
               datetime.fromtimestamp(unit['local_mtime_ns'] / 1e9, timezone.utc),
               datetime.fromisoformat(unit['ingest_date']).replace(tzinfo=timezone.utc))


def _processed_files(config, row: dict, unit: dict) -> list:
    """Validate every remaining artifact before deleting any of the exact names."""
    path = safe_path(Path(unit['local_path']), config.processed_root)
    if not row.get('retention_started_at_utc'):
        check_local(unit, config)
    elif path.exists():
        stat = path.stat()
        if (stat.st_size, stat.st_mtime_ns) != (unit['local_size_bytes'], unit['local_mtime_ns']):
            raise ValueError('Retention source identity conflict')
    manifest = read_json(safe_path(Path(unit['crawler_manifest']), config.processed_root))
    entries = manifest.get('units', [])
    if (len(entries) != 1 or manifest.get('status') != 'success' or
            manifest.get('run_id') != unit['crawler_run_id'] or manifest.get('batch_id') != unit['batch_id'] or
            any(entries[0].get(key) != unit[key] for key in ('source', 'category', 'ingest_date', 'batch_id'))):
        raise ValueError('Crawler unit is no longer finalized')
    descriptor = entries[0]['jsonl']
    if (descriptor.get('sha256'), descriptor.get('bytes')) != (unit['local_sha256'], unit['local_size_bytes']):
        raise ValueError('Crawler/ledger retention identity conflict')
    files = [path.parent / f'_SUCCESS_{unit["category"]}', path]
    csv = path.parent / f'products_{unit["category"]}.csv'
    if csv.exists():
        csv = safe_path(csv, config.processed_root)
        metadata = entries[0].get('csv', {})
        if (metadata.get('path') != csv.relative_to(config.processed_root).as_posix() or
                csv.stat().st_size != metadata.get('bytes') or
                (metadata.get('mtime_ns') is not None and csv.stat().st_mtime_ns != metadata['mtime_ns']) or
                (metadata.get('mtime_ns') is None and hash_file(csv) != metadata.get('sha256'))):
            raise ValueError('CSV retention identity conflict')
        files.append(csv)
    return [safe_path(item, config.processed_root) for item in files if item.exists()]


def retain_local(client, config, *, now: datetime | None = None, dry_run: bool = True) -> dict:
    """Caller also holds crawler_serial pool to exclude crawler tasks and raw retries."""
    now = now or datetime.now(timezone.utc)
    ledger = Ledger(config.state_path)
    result = {'processed_eligible': 0, 'processed_deleted': 0, 'raw_eligible': 0, 'raw_deleted': 0,
              'kept': 0, 'errors': 0, 'dry_run': dry_run}
    try:
        client.head_bucket(Bucket=config.bucket)
    except Exception as error:
        LOGGER.warning('retention_disabled error=%s', safe_error_label(error))
        result['errors'] = 1
        return result
    groups = {}
    for row in ledger.rows():
        unit = json.loads(row['unit_json'])
        if unit.get('planning_error'):
            result['kept'] += 1
            continue
        groups.setdefault((unit['source'], unit['ingest_date'], unit['batch_id']), []).append(unit)
        if row.get('local_deleted_at_utc') or _age(unit) >= now - timedelta(days=config.processed_days):
            continue
        try:
            with ledger.lock(unit['id']):
                if not verify_commit(client, config, unit):
                    result['kept'] += 1
                    continue
                files = _processed_files(config, row, unit)
                result['processed_eligible'] += 1
                LOGGER.info('retention_plan unit=%s files=%s dry_run=%s', unit['id'], [str(path) for path in files], dry_run)
                if not dry_run:
                    ledger.retention_receipt(unit['id'])
                    for path in files:
                        safe_path(path, config.processed_root).unlink()  # Marker revoked first.
                    ledger.retention_receipt(unit['id'], done=True)
                    ledger.update(unit['id'], 'COMMITTED')
                    result['processed_deleted'] += 1
        except Exception as error:
            result['errors'] += 1
            LOGGER.warning('retention_kept unit=%s error=%s', unit['id'], safe_error_label(error))
    for (source, day, batch), units in groups.items():
        if any(_age(unit) >= now - timedelta(days=config.raw_days) for unit in units):
            continue
        try:
            raw_root = config.data_root / 'raw'
            target = safe_path(raw_root / source / f'batch_date={day}' / f'run_id={batch}', raw_root)
            if not target.is_dir():
                continue
            root = Path(units[0]['crawler_manifest']).parent.parent
            plan = read_json(safe_path(root / 'plan.json', config.processed_root))
            report = read_json(safe_path(root / 'report.json', config.processed_root))
            ownership_root = config.data_root / 'state/orchestration'
            ownership = read_json(safe_path(ownership_root / source / batch / 'run.json', ownership_root))
            if (report.get('status') not in ('success', 'partial') or report.get('run_id') != plan['run_id'] or
                    report.get('batch_id') != batch or ownership != {'run_id': plan['run_id'], 'batch_id': batch}):
                continue
            jobs = [job for job in plan['jobs'] if job['source'] == source]
            if {job['category'] for job in jobs} != {unit['category'] for unit in units}:
                continue  # Shared raw cache may still be required by failed/unregistered categories.
            with ExitStack() as locks:
                for unit in sorted(units, key=lambda item: item['id']):
                    locks.enter_context(ledger.lock(unit['id']))
                    payload = read_json(safe_path(Path(unit['crawler_manifest']), config.processed_root))
                    if (payload.get('status') != 'success' or payload.get('run_id') != plan['run_id'] or
                            payload.get('batch_id') != batch or not verify_commit(client, config, unit)):
                        raise ValueError('Raw category is not remotely committed/finalized')
                paths = chain((target,), target.rglob('*'))
                for path in paths:
                    safe_path(path, raw_root)
                    if datetime.fromtimestamp(path.stat().st_mtime, timezone.utc) >= now - timedelta(days=config.raw_days):
                        raise ValueError('Raw cache contains recent/active files')
                result['raw_eligible'] += 1
                LOGGER.info('raw_retention_plan path=%s dry_run=%s', target, dry_run)
                if not dry_run:
                    # Exact, resolved batch target only; state/manifests are outside raw_root.
                    verified = safe_path(target, raw_root)
                    if verified.resolve() == raw_root.resolve() or verified.name != f'run_id={batch}':
                        raise ValueError('Unsafe raw deletion target')
                    shutil.rmtree(verified)
                    result['raw_deleted'] += 1
        except Exception as error:
            result['errors'] += 1
            LOGGER.warning('raw_retention_kept source=%s batch_id=%s error=%s', source, batch, safe_error_label(error))
    LOGGER.info('retention_summary=%s', result)
    return result
