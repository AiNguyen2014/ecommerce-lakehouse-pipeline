"""Exact plan/unit metadata reader. Never walks product trees or revalidates datasets."""
from datetime import date, datetime, timezone
import hashlib
import json
from pathlib import Path
import re

from crawler_orchestration import SOURCES
from crawler_batch import _contract
from lakehouse_transfer.ledger import Ledger

NAME = re.compile(r'[a-z0-9][a-z0-9_]*')
BATCH = re.compile(r'[A-Za-z0-9][A-Za-z0-9_-]{0,127}')


def safe_path(path: Path, root: Path) -> Path:
    path, root = Path(path).absolute(), Path(root).resolve()
    if not path.is_relative_to(root) or not path.resolve().is_relative_to(root):
        raise ValueError('Path escapes configured storage root')
    for item in (path, *path.parents):
        if item == root:
            break
        if item.is_symlink() or (hasattr(item, 'is_junction') and item.is_junction()):
            raise ValueError('Symlinks are not permitted in transfer paths')
    return path


def read_json(path: Path) -> dict:
    with path.open('rb') as handle:
        payload = handle.read(4 * 1024 * 1024 + 1)
    if len(payload) > 4 * 1024 * 1024:
        raise ValueError('Control manifest exceeds 4 MiB limit')
    value = json.loads(payload)
    if not isinstance(value, dict):
        raise ValueError('Control manifest must be an object')
    return value


def batch_context(config, conf: dict) -> dict:
    day, batch = conf.get('ingest_date'), conf.get('batch_id')
    if not isinstance(day, str) or date.fromisoformat(day).isoformat() != day:
        raise ValueError('Exact ingest_date is required')
    config.ensure_ingest_date_allowed(day)
    if not isinstance(batch, str) or not BATCH.fullmatch(batch):
        raise ValueError('Exact batch_id is required')
    root = config.processed_root / '_manifests' / f'ingest_date={day}' / f'batch={batch}'
    if conf.get('manifest_root') and Path(conf['manifest_root']).absolute() != root.absolute():
        raise ValueError('manifest_root differs from exact configured batch path')
    safe_path(root, config.processed_root)
    return {'ingest_date': day, 'batch_id': batch, 'manifest_root': str(root)}


def hash_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open('rb') as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b''):
            digest.update(chunk)
    return digest.hexdigest()


def check_local(unit: dict, config) -> None:
    path = safe_path(Path(unit['local_path']), config.processed_root)
    marker = safe_path(path.parent / f'_SUCCESS_{unit["category"]}', config.processed_root)
    stat = path.stat()
    if not path.is_file() or not marker.is_file():
        raise ValueError('Missing finalized local JSONL or completion marker')
    if (stat.st_size, stat.st_mtime_ns) != (unit['local_size_bytes'], unit['local_mtime_ns']):
        raise ValueError('Local source identity changed since crawler publication')


def load_batch(config, context: dict, *, selected: list | None = None, skip_ids=(), _plan=None) -> list:
    config.ensure_ingest_date_allowed(context['ingest_date'])
    root = safe_path(Path(context['manifest_root']), config.processed_root)
    plan = _plan or read_json(safe_path(root / 'plan.json', config.processed_root))
    if plan.get('schema_version') != 1 or not plan.get('run_id') or not isinstance(plan.get('jobs'), list):
        raise ValueError('Invalid crawler plan')
    units, seen = [], set()
    ledger = Ledger(config.state_path) if config.state_path.is_file() else None
    requested = {(item['source'], item['category']) for item in selected or []}
    for job in plan['jobs']:
        source, category = job['source'], job['category']
        if (source not in SOURCES or not NAME.fullmatch(category) or
                job['ingest_date'] != context['ingest_date'] or job['batch_id'] != context['batch_id'] or
                job['run_id'] != plan['run_id'] or (source, category) in seen):
            raise ValueError('Invalid/duplicate crawler plan identity')
        seen.add((source, category))
        if '/'.join((source, job['ingest_date'], job['batch_id'], category)) in skip_ids:
            continue
        if requested and (source, category) not in requested:
            continue
        path = safe_path(root / 'units' / f'{source}__{category}.json', config.processed_root)
        if not path.is_file():
            continue  # A failed/killed crawler may not have reached publication.
        payload = read_json(path)
        if payload.get('status') in ('pending', 'failed'):
            continue
        if (payload.get('schema_version') not in (1, 2) or payload.get('status') != 'success' or
                payload.get('run_id') != plan['run_id'] or payload.get('batch_id') != job['batch_id'] or
                payload.get('contract') != _contract(job) or payload.get('expected_units') != 1 or
                not isinstance(payload.get('units'), list) or len(payload['units']) != 1):
            raise ValueError('Invalid successful crawler unit manifest')
        entry = payload['units'][0]
        if any(entry.get(key) != job[key] for key in ('source', 'category', 'ingest_date', 'batch_id')):
            raise ValueError('Unit entry differs from frozen plan')
        if entry.get('output_kind') not in ('catalog_snapshot', 'bounded_snapshot'):
            raise ValueError('V2 snapshot namespace does not accept incremental profiles')
        relative = f'{source}/ingest_date={job["ingest_date"]}/batch={job["batch_id"]}'
        descriptor = entry.get('jsonl', {})
        if (descriptor.get('path') != relative + f'/products_{category}.json' or
                entry.get('marker') != relative + f'/_SUCCESS_{category}' or
                type(descriptor.get('bytes')) is not int or descriptor['bytes'] < 0 or
                not isinstance(descriptor.get('sha256'), str) or not re.fullmatch('[0-9a-f]{64}', descriptor['sha256'])):
            raise ValueError('Invalid canonical JSONL metadata/path')
        local = safe_path(config.processed_root / descriptor['path'], config.processed_root)
        prefix = f'source={source}/ingest_date={job["ingest_date"]}/batch_id={job["batch_id"]}/category={category}'
        unit_id = '/'.join((source, job['ingest_date'], job['batch_id'], category))
        mtime = descriptor.get('mtime_ns')
        if mtime is None:
            old = ledger.get(unit_id) if ledger else None
            if old and (old['local_path'], old['local_sha256'], old['local_size_bytes']) == (str(local), descriptor['sha256'], descriptor['bytes']):
                mtime = old['local_mtime_ns']
            else:
                before = local.stat()
                digest = hash_file(local)
                after = local.stat()
                if digest != descriptor['sha256'] or (after.st_size, after.st_mtime_ns) != (before.st_size, before.st_mtime_ns):
                    raise ValueError('Legacy crawler source failed checksum/identity validation')
                mtime = before.st_mtime_ns
        if type(mtime) is not int or mtime < 0:
            raise ValueError('Invalid local mtime_ns')
        unit = {key: job[key] for key in ('source', 'category', 'ingest_date', 'batch_id')}
        unit.update(id=unit_id, local_path=str(local), local_size_bytes=descriptor['bytes'],
                    local_sha256=descriptor['sha256'], local_mtime_ns=mtime,
                    remote_prefix=prefix, remote_key=prefix + '/products.jsonl',
                    crawler_manifest=str(path), crawler_run_id=payload['run_id'],
                    crawler_completed_at_utc=payload.get('completed_at_utc') or
                    datetime.fromtimestamp(path.stat().st_mtime, timezone.utc).isoformat())
        # Additive control metadata: present only on manifests produced after
        # the crawler block was introduced. Absent on older units, which is the
        # expected "no crawl controls recorded" case - never a validation error.
        controls = entry.get('crawler')
        if controls is not None:
            unit['crawler_controls'] = controls
        check_local(unit, config)
        if datetime.fromisoformat(unit['crawler_completed_at_utc']).tzinfo is None:
            raise ValueError('Crawler completion time must include a timezone')
        units.append(unit)
    if requested - seen:
        raise ValueError('Selected categories are absent from exact batch plan')
    return units
