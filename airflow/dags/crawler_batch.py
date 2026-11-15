"""Daily selection and versioned, hash-verified input manifests; no Airflow imports."""
import hashlib
from datetime import datetime, timezone
import json
import logging
import os
from pathlib import Path
import re
import tempfile

from crawler_orchestration import preflight, run_job, validate_output, _schema, _claim

VIETNAM_SOURCES = ('cellphones', 'fptshop', 'phongvu', 'hoanghamobile', 'phucanh', 'thuancomputer')
LOGGER = logging.getLogger(__name__)


def daily_units(inventory):
    units = [{'source': source, 'category': category} for source in VIETNAM_SOURCES
             for category, entry in sorted(inventory.get(source, {}).items()) if entry.get('enabled') is True]
    if not units:
        raise ValueError('No enabled Vietnam categories discovered')
    return units


def _contract(job):
    return hashlib.sha256(json.dumps(job, sort_keys=True, separators=(',', ':')).encode()).hexdigest()


def _root(settings, job):
    if (not re.fullmatch(r'\d{8}T\d{6}Z', job['batch_id'])
            or not re.fullmatch(r'\d{4}-\d{2}-\d{2}', job['ingest_date'])
            or not re.fullmatch(r'[a-z0-9_]+', job['source'])
            or not re.fullmatch(r'[a-z0-9_]+', job['category'])):
        raise ValueError('Invalid manifest identity')
    return settings.output_root / '_manifests' / f'ingest_date={job["ingest_date"]}' / f'batch={job["batch_id"]}'


def _atomic(path, payload):
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = None
    try:
        with tempfile.NamedTemporaryFile(mode='w', encoding='utf-8', dir=path.parent,
                                         prefix='.manifest-', suffix='.tmp', delete=False) as handle:
            temporary = Path(handle.name)
            json.dump(payload, handle, ensure_ascii=False, allow_nan=False, indent=2)
            handle.write('\n')
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(temporary, path)
    finally:
        if temporary and temporary.exists():
            temporary.unlink()


def initialize_batch(settings, jobs):
    if not jobs:
        raise ValueError('Cannot publish an empty daily plan')
    root = _root(settings, jobs[0])
    if any(_root(settings, job) != root or job['run_id'] != jobs[0]['run_id'] for job in jobs):
        raise ValueError('Daily plan contains different run identities')
    _claim(root / 'plan.json', {'schema_version': 1, 'run_id': jobs[0]['run_id'], 'jobs': jobs})
    LOGGER.info('daily_plan_created units=%s batch=%s', len(jobs), jobs[0]['batch_id'])
    return jobs


def _checksum(path):
    result = hashlib.sha256()
    with path.open('rb') as handle:
        for chunk in iter(lambda: handle.read(65536), b''):
            result.update(chunk)
    return result.hexdigest()


def _crawler_block(job):
    """Frozen crawl control metadata, recorded on the unit manifest.

    Derived only from the frozen plan job so the transfer side (and Silver)
    know exactly how the batch was produced. It is additive: strict consumers
    read specific keys, never the full set, and it never gates ingestion.
    """
    mode = job.get('mode', 'full')
    block = {'mode': mode, 'crawl_scope': job.get('crawl_scope', 'bounded'),
             'max_pages': job['max_pages'], 'max_products': job['max_products'],
             'min_records': job['min_records'], 'delisting_enabled': False}
    if mode == 'incremental':
        block.update(state_profile=job.get('state_profile'),
                     detail_refresh_hours=job.get('detail_refresh_hours'),
                     state_path=job.get('state_path'),
                     listing_url=job.get('listing_url'))
    if job.get('listing_transport'):
        block['listing_transport'] = job['listing_transport']
    return block


def _entry(settings, job):
    fields = _schema(settings)
    validated = validate_output(job, fields, crawler_root=settings.crawler_root)
    root = settings.output_root.resolve()
    directory = Path(job['output_dir']).resolve()
    if not directory.is_relative_to(root):
        raise ValueError('Output escapes the centralized processed root')
    entry = {'source': job['source'], 'category': job['category'], 'batch_id': job['batch_id'],
             'ingest_date': job['ingest_date'], 'records': validated['records'],
             'output_kind': validated.get('output_kind', 'bounded_snapshot'),
             'coverage_complete': validated.get('coverage_complete', False), 'delisting_enabled': False,
             'scope': {'start_page': 1, 'max_pages': job['max_pages'], 'max_products': job['max_products'],
                       'product_cap_semantics': 'detail_count' if job['source'] == 'cellphones' else
                       'full_listing_page' if job['source'] == 'phongvu' else 'selected_items' if
                       job.get('mode') == 'incremental' else 'output_records'},
             # Crawler control metadata, frozen from the plan job so the transfer
             # side (and Silver) know exactly how this batch was produced. It is
             # additive: strict consumers read specific keys, never the full set.
             'crawler': _crawler_block(job),
             'marker': (directory / f'_SUCCESS_{job["category"]}').relative_to(root).as_posix()}
    if validated.get('coverage_complete'):
        proof = Path(validated['catalog_proof'])
        entry['catalog_proof'] = {'path':proof.relative_to(root).as_posix(),
                                  'sha256':_checksum(proof), 'bytes':proof.stat().st_size}
    for name, suffix in (('jsonl', 'json'), ('csv', 'csv')):
        path = directory / f'products_{job["category"]}.{suffix}'
        if name == 'csv' and not path.exists():
            continue
        before = path.stat()
        checksum = _checksum(path)
        after = path.stat()
        if (before.st_size, before.st_mtime_ns) != (after.st_size, after.st_mtime_ns):
            raise ValueError('Crawler output changed while recording file identity')
        entry[name] = {'path': path.relative_to(root).as_posix(), 'sha256': checksum,
                       'bytes': after.st_size, 'mtime_ns': after.st_mtime_ns}
    return entry


def execute_unit(settings, job):
    root = _root(settings, job)
    plan = json.loads((root / 'plan.json').read_text(encoding='utf-8'))
    if plan['run_id'] != job['run_id'] or job not in plan['jobs']:
        raise ValueError('Unit does not belong to the frozen daily plan')
    path = root / 'units' / f'{job["source"]}__{job["category"]}.json'
    status = {'schema_version': 2 if job.get('crawl_scope') == 'catalog' else 1, 'schema_fields': _schema(settings), 'run_id': job['run_id'],
              'batch_id': job['batch_id'], 'contract': _contract(job), 'coverage_complete': False,
              'status': 'pending', 'expected_units': 1, 'units': []}
    _atomic(path, status)  # A killed attempt cannot leave a previous success status visible.
    try:
        preflight(settings, [job])
        result = run_job(settings, job)
        entry = _entry(settings, job)
        status.update(status='success', units=[entry], coverage_complete=entry['coverage_complete'],
                      completed_at_utc=datetime.now(timezone.utc).isoformat())
        _atomic(path, status)
        LOGGER.info('daily_unit_ready source=%s category=%s records=%s', job['source'], job['category'], result['records'])
        return result | {'manifest': str(path)}
    except Exception as error:
        status.update(status='failed', units=[], error_type=type(error).__name__)
        _atomic(path, status)
        raise


def finalize_batch(settings, jobs):
    root = _root(settings, jobs[0])
    plan = json.loads((root / 'plan.json').read_text(encoding='utf-8'))
    if plan['jobs'] != jobs:
        raise ValueError('Finalizer plan differs from frozen selection')
    units, failures = [], []
    for job in jobs:
        path = root / 'units' / f'{job["source"]}__{job["category"]}.json'
        try:
            value = json.loads(path.read_text(encoding='utf-8'))
            if value.get('run_id') != job['run_id'] or value.get('contract') != _contract(job):
                raise ValueError('Unit manifest identity mismatch')
            value = read_ingest_manifest(path, settings.output_root, expected_fields=_schema(settings))
            expected = _entry(settings, job)
            # Manifests created before V2 do not yet have stat identity extensions.
            for kind in ('jsonl', 'csv'):
                if kind in expected and 'mtime_ns' not in value['units'][0][kind]:
                    expected[kind].pop('mtime_ns', None)
            if value['units'] != [expected]:
                raise ValueError('Unit manifest does not describe the planned output')
            units.extend(value['units'])
        except (OSError, ValueError, KeyError, TypeError) as error:
            failures.append({'source': job['source'], 'category': job['category'], 'error_type': type(error).__name__})
    catalog = all(job.get('crawl_scope') == 'catalog' for job in jobs)
    report = {'schema_version': 2 if catalog else 1, 'schema_fields': _schema(settings), 'run_id': jobs[0]['run_id'],
              'batch_id': jobs[0]['batch_id'], 'ingest_date': jobs[0]['ingest_date'],
              'status': 'partial' if failures else 'success', 'expected_units': len(jobs),
              'successful_units': len(units), 'failed_units': len(failures), 'units': units,
              'failures': failures, 'coverage_complete': catalog and not failures, 'delisting_enabled': False}
    _atomic(root / 'report.json', report)
    LOGGER.info('daily_batch_summary successful=%s failed=%s batch=%s', len(units), len(failures), jobs[0]['batch_id'])
    if failures:
        raise RuntimeError(f'{len(failures)}/{len(jobs)} units not ready; successful unit manifests remain ingestible; see {root / "report.json"}')
    path = root / 'manifest.json'
    if path.exists():
        if json.loads(path.read_text(encoding='utf-8')) != report:
            raise ValueError('Completed batch manifest cannot change')
    else:
        _atomic(path, report)
    return {'manifest': str(path), 'units': len(units), 'records': sum(x['records'] for x in units)}


def read_ingest_manifest(path, data_root, *, expected_fields=None):
    """Validate only explicit products files; never glob raw/state/partial output."""
    payload = json.loads(Path(path).read_text(encoding='utf-8'))
    fields = payload.get('schema_fields')
    catalog = payload.get('schema_version') == 2
    if (payload.get('schema_version') not in (1,2) or payload.get('status') != 'success'
            or payload.get('coverage_complete') is not catalog or not isinstance(fields, list)
            or len(fields) != 22 or any(not isinstance(x, str) for x in fields) or len(set(fields)) != 22 or
            (expected_fields is not None and fields != expected_fields)
            or not payload.get('units') or payload.get('expected_units') != len(payload['units'])):
        raise ValueError('Manifest is not a complete supported ingest contract')
    root = Path(data_root).resolve()
    seen = set()
    for entry in payload['units']:
        key = (entry['source'], entry['category'])
        if (key in seen or entry.get('coverage_complete') is not catalog or entry.get('delisting_enabled') is not False
                or entry['batch_id'] != payload['batch_id'] or type(entry['records']) is not int or entry['records'] < 0):
            raise ValueError('Duplicate unit or unsupported coverage claims')
        seen.add(key)
        paths = {}
        for kind in ('jsonl', *(('csv',) if 'csv' in entry else ()), 'marker'):
            relative = entry[kind] if kind == 'marker' else entry[kind]['path']
            path = (root / relative).resolve()
            if (Path(relative).is_absolute() or not path.is_relative_to(root) or not path.is_file()
                    or path.name != (f'_SUCCESS_{entry["category"]}' if kind == 'marker' else
                                     f'products_{entry["category"]}.{"json" if kind == "jsonl" else "csv"}')):
                raise ValueError('Manifest path/marker invalid')
            if kind != 'marker' and (_checksum(path) != entry[kind]['sha256'] or path.stat().st_size != entry[kind]['bytes']):
                raise ValueError('Product output failed manifest integrity check')
            paths[kind] = path
        if len({p.parent for p in paths.values()}) != 1 or entry['output_kind'] not in (('catalog_snapshot',) if catalog else ('bounded_snapshot', 'incremental_delta')):
            raise ValueError('Files are not a single supported category batch')
        parts = paths['jsonl'].parent.relative_to(root).parts
        suffix = (entry['source'], f'ingest_date={entry["ingest_date"]}', f'batch={entry["batch_id"]}')
        if ((entry['output_kind'] in ('bounded_snapshot','catalog_snapshot') and parts != suffix) or
                (entry['output_kind'] == 'incremental_delta' and
                 (len(parts) != 5 or parts[0] != 'incremental' or parts[2:] != suffix))):
            raise ValueError('Output kind/source/date/batch differs from directory identity')
        # Pair/schema/source/category validation uses the existing streaming validator.
        job = {'source': entry['source'], 'category': entry['category'], 'output_dir': str(paths['jsonl'].parent),
               'min_records': 0}
        if catalog:
            descriptor = entry.get('catalog_proof', {})
            proof_path = (root / descriptor.get('path','')).resolve()
            if (proof_path.parent != paths['jsonl'].parent or proof_path.name != f'_CATALOG_{entry["category"]}.json'
                    or not proof_path.is_file() or _checksum(proof_path) != descriptor.get('sha256')
                    or proof_path.stat().st_size != descriptor.get('bytes')):
                raise ValueError('Catalog proof integrity/path mismatch')
            job.update(crawl_scope='catalog', batch_id=entry['batch_id'])
        if validate_output(job, fields)['records'] != entry['records']:
            raise ValueError('Manifest record count differs from paired data files')
    return payload
