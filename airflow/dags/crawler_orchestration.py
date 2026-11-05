"""Airflow boundary for the existing crawler CLI; no Airflow imports or crawl at import."""
from __future__ import annotations

import csv
from contextlib import ExitStack
from dataclasses import dataclass
from datetime import datetime, timezone
import importlib.util
import json
import logging
import math
import os
from pathlib import Path
import queue
import re
import signal
import shutil
import sqlite3
import subprocess
import tempfile
import threading
import time

SOURCES = ('cellphones', 'fptshop', 'phongvu', 'hoanghamobile', 'phucanh', 'thuancomputer', 'ebay')
HTTP_SOURCES = ('hoanghamobile', 'phucanh', 'thuancomputer')
LOGGER = logging.getLogger(__name__)


@dataclass(frozen=True)
class Settings:
    crawler_root: Path
    output_root: Path
    python_executable: str
    data_root: Path | None = None

    @classmethod
    def from_env(cls):
        return cls(Path(os.getenv('LAKEHOUSE_CRAWLERS_ROOT', '/opt/lakehouse/crawlers')),
                   Path(os.getenv('LAKEHOUSE_OUTPUT_ROOT', '/opt/airflow/data/processed')),
                   os.getenv('LAKEHOUSE_CRAWLER_PYTHON', '/opt/crawler-venv/bin/python'),
                   Path(os.getenv('LAKEHOUSE_DATA_ROOT', '/opt/airflow/data')))

    def storage(self, source):
        cwd = self.crawler_root / source
        if self.data_root is None:
            return cwd / 'data/raw', cwd / 'logs', cwd / '.runtime/airflow'
        return (self.data_root / 'raw' / source, self.data_root / 'logs/crawlers' / source,
                self.data_root / 'state/orchestration' / source)


def child_environment():
    """Crawlers need source credentials, not Airflow's metadata/authentication secrets."""
    environment = {key: value for key, value in os.environ.items()
                   if not key.startswith('AIRFLOW__') and key not in
                   {'POSTGRES_PASSWORD', 'AIRFLOW_JWT_SECRET', 'AIRFLOW_FERNET_KEY'}}
    environment.update(PYTHONUNBUFFERED='1', PYTHONDONTWRITEBYTECODE='1')
    return environment


def discover(settings, sources=SOURCES):
    inventory = {}
    for source in sources:
        result = subprocess.run([settings.python_executable, '-B', '-m', 'src.main',
                                 '--list-categories', '--json'],
                                cwd=settings.crawler_root / source, env=child_environment(),
                                capture_output=True, text=True, encoding='utf-8', timeout=30)
        if result.returncode:
            raise RuntimeError(f'{source}: category discovery failed (exit {result.returncode})')
        entries = json.loads(result.stdout)
        if not isinstance(entries, dict) or not entries:
            raise ValueError(f'{source}: invalid category inventory')
        inventory[source] = entries
    return inventory


def _integer(params, key, default, minimum, maximum):
    value = params.get(key, default)
    if type(value) is not int or not minimum <= value <= maximum:
        raise ValueError(f'{key} must be an integer in [{minimum}, {maximum}]')
    return value


def build_plan(settings, inventory, params, run_id, run_timestamp):
    """Resolve only explicitly selected enabled units; preserve identity across retries."""
    units = params.get('units', [{'source': 'hoanghamobile', 'category': 'laptop'}])
    if not isinstance(units, list) or not 1 <= len(units) <= 232:
        raise ValueError('units must contain between 1 and 232 explicit source/category pairs')
    mode = params.get('mode', 'full')
    scope = params.get('crawl_scope', 'bounded')
    if scope not in ('bounded', 'catalog') or (scope == 'catalog' and mode != 'full'):
        raise ValueError('catalog scope requires mode=full')
    catalog = scope == 'catalog'
    profile = params.get('state_profile', 'default')
    refresh = _integer(params, 'detail_refresh_hours', 168, 1, 8760)
    if mode not in ('full', 'incremental'):
        raise ValueError('mode must be full or incremental')
    if not isinstance(profile, str) or not re.fullmatch(r'[a-z0-9][a-z0-9_-]{0,63}', profile):
        raise ValueError('state_profile must be a safe lowercase profile name')
    controls = {
        'max_pages': _integer(params, 'max_pages', 1, 1, 50),
        'max_products': _integer(params, 'max_products', 5, 1, 200),
        'memory_mb': _integer(params, 'memory_mb', 512, 128, 1500),
        'request_timeout': _integer(params, 'request_timeout', 20, 1, 60),
        'request_retries': _integer(params, 'request_retries', 1, 0, 3),
        'delay_ms': _integer(params, 'delay_ms', 1500, 1000, 10000),
        'min_records': _integer(params, 'min_records', 1, 0, 200),
    }
    floor = params.get('min_free_disk_gb', 2)
    if type(floor) not in (int, float) or not math.isfinite(floor) or floor < 2:
        raise ValueError('min_free_disk_gb must be finite and at least 2')
    controls['min_free_disk_gb'] = floor
    if catalog:
        controls.update(max_pages=None, max_products=0, crawl_scope='catalog',
                        unit_timeout_seconds=_integer(params, 'unit_timeout_minutes', 180, 10, 720) * 60)
    if mode == 'full' and not catalog and controls['min_records'] > controls['max_products']:
        raise ValueError('min_records exceeds max_products')
    timestamp = datetime.fromisoformat(run_timestamp.replace('Z', '+00:00'))
    if timestamp.tzinfo is None or not isinstance(run_id, str) or not run_id:
        raise ValueError('A run identity and timezone-aware run timestamp are required')
    timestamp = timestamp.astimezone(timezone.utc)
    batch_id, date = timestamp.strftime('%Y%m%dT%H%M%SZ'), timestamp.date().isoformat()
    selected, jobs = set(), []
    for unit in units:
        if not isinstance(unit, dict) or set(unit) != {'source', 'category'}:
            raise ValueError('Each unit requires exactly source and category')
        source, category = unit['source'], unit['category']
        if source not in SOURCES or not isinstance(category, str) or not re.fullmatch(r'[a-z0-9][a-z0-9_]*', category):
            raise ValueError('Invalid source/category')
        entry = inventory.get(source, {}).get(category)
        if not entry or entry.get('enabled') is not True or (source, category) in selected:
            raise ValueError(f'{source}/{category}: unknown, disabled or duplicate unit')
        if catalog and source == 'ebay':
            raise ValueError('eBay is excluded from full catalog')
        if source == 'phongvu' and not catalog and controls['max_pages'] != 1:
            raise ValueError('Phong Vu only supports page 1')
        if mode == 'incremental' and (source, category) != ('phucanh', 'laptop'):
            raise ValueError('Incremental currently supports only phucanh/laptop')
        selected.add((source, category))
        output_base = settings.output_root / source
        incremental = {}
        if mode == 'incremental':
            output_base = settings.output_root / 'incremental' / profile / source
            incremental = {'mode': mode, 'state_profile': profile, 'detail_refresh_hours': refresh,
                           'state_path': str((settings.data_root / 'state/incremental' if settings.data_root else
                                              settings.output_root / '.state') / profile / 'phucanh_laptop.sqlite3'),
                           'listing_url': entry['url']}
        if source in ('cellphones', 'fptshop') and 'listing_transport' in params:
            transport = params['listing_transport']
            if transport not in ('http', 'browser') or (transport == 'http' and not catalog and controls['max_pages'] != 1):
                raise ValueError('HTTP listing currently requires exactly one page; select browser for pagination')
            incremental['listing_transport'] = transport
        jobs.append(dict(source=source, category=category, run_id=run_id, batch_id=batch_id,
                         ingest_date=date, output_root=str(output_base),
                         output_dir=str(output_base / f'ingest_date={date}' / f'batch={batch_id}'),
                         priority=entry.get('priority', 10), **controls, **incremental))
    return sorted(jobs, key=lambda job: (-job['priority'], job['source'], job['category']))


def command_for(settings, job):
    command = [settings.python_executable, '-B', '-m', 'src.main', '--category', job['category'],
               '--mode', job.get('mode', 'full'), '--start-page', '1',
               '--batch-id', job['batch_id'], '--output-root', job['output_root'],
               '--max-memory-mb', str(job['memory_mb']),
               '--min-free-disk-gb', str(job['min_free_disk_gb']), '--log-level', 'INFO']
    catalog = job.get('crawl_scope') == 'catalog'
    command += ['--until-end'] if catalog else ['--max-pages', str(job['max_pages'])]
    source = job['source']
    if settings.data_root is not None:
        command += ['--data-root', str(settings.data_root)]
    if source != 'phongvu' or catalog:
        command += ['--delay-ms', str(job['delay_ms'])]
    if not catalog and (source in HTTP_SOURCES or source == 'fptshop'):
        command += ['--max-products', str(job['max_products'])]
    elif not catalog and source == 'cellphones':
        command += ['--max-details', str(job['max_products'])]
    elif source == 'ebay':
        command += ['--max-items-per-keyword', str(job['max_products'])]
    if source in HTTP_SOURCES or (source == 'phongvu' and catalog):
        command += ['--timeout', str(job['request_timeout']), '--max-retries', str(job['request_retries'])]
    if 'listing_transport' in job:
        command += ['--listing-transport', job['listing_transport'], '--timeout', str(job['request_timeout']),
                    '--max-retries', str(job['request_retries'])]
    if job.get('mode') == 'incremental':
        command += ['--state-path', job['state_path'], '--detail-refresh-hours', str(job['detail_refresh_hours'])]
    return command


def _stop_process(process):
    if os.name == 'posix':
        # Include descendants even if the parent exited while a child holds stdout open.
        try:
            os.killpg(process.pid, signal.SIGTERM)
        except ProcessLookupError:
            return
        time.sleep(0.1)
        try:
            os.killpg(process.pid, signal.SIGKILL)
        except ProcessLookupError:
            pass
    elif process.poll() is None:
        process.kill()
    process.wait(timeout=5)


def preflight(settings, jobs):
    """Check the task environment without website requests or a browser launch."""
    if not Path(settings.python_executable).is_file():
        raise ValueError('Crawler Linux interpreter missing; build the scheduler image')
    probe = subprocess.run([settings.python_executable, '-B', '-c',
                            'import requests, bs4, psutil, dotenv, lxml, pandas, yaml, playwright'],
                           capture_output=True, env=child_environment(), timeout=30)
    if probe.returncode:
        raise ValueError('Crawler runtime dependencies missing; rebuild the scheduler image')
    limit_file, usage_file = Path('/sys/fs/cgroup/memory.max'), Path('/sys/fs/cgroup/memory.current')
    if jobs and limit_file.exists() and usage_file.exists():
        limit, usage = limit_file.read_text().strip(), int(usage_file.read_text())
        if limit != 'max' and usage + (max(job['memory_mb'] for job in jobs) + 128) * 1024**2 > int(limit):
            raise ValueError('Insufficient container RAM headroom for Airflow plus crawler guard')
    for job in jobs:
        cwd = settings.crawler_root / job['source']
        for path in (*settings.storage(job['source']), Path(job['output_root'])):
            path.mkdir(parents=True, exist_ok=True)
            if shutil.disk_usage(path).free / 1024**3 < job['min_free_disk_gb']:
                raise ValueError(f'Insufficient free disk: {path}')
            with tempfile.TemporaryFile(dir=path) as handle:
                handle.write(b'preflight')
                handle.flush()
                os.fsync(handle.fileno())
        if job.get('mode') == 'incremental':
            state_dir = Path(job['state_path']).parent
            state_dir.mkdir(parents=True, exist_ok=True)
            if shutil.disk_usage(state_dir).free / 1024**3 < job['min_free_disk_gb']:
                raise ValueError('Insufficient free disk for incremental state')
            with tempfile.TemporaryFile(dir=state_dir) as handle:
                handle.write(b'preflight')
                handle.flush()
                os.fsync(handle.fileno())
        if job['source'] in ('cellphones', 'fptshop') and job.get('listing_transport') != 'http' and job.get('crawl_scope') != 'catalog':
            browser_root = Path(os.getenv('PLAYWRIGHT_BROWSERS_PATH', '/opt/playwright'))
            if not any(browser_root.glob('chromium*/*/chrome*')):
                raise ValueError('Chromium missing; build scheduler target crawler-browser-runtime')
        if job['source'] == 'ebay':
            result = subprocess.run([settings.python_executable, '-B', '-c',
                                     'import os; from dotenv import load_dotenv; load_dotenv(); '
                                     'raise SystemExit(0 if os.getenv("EBAY_ACCESS_TOKEN") or '
                                     '(os.getenv("EBAY_CLIENT_ID") and os.getenv("EBAY_CLIENT_SECRET")) else 1)'],
                                    cwd=cwd, env=child_environment(), capture_output=True, timeout=15)
            if result.returncode:
                raise ValueError('eBay credentials missing; inject into the scheduler runtime')
        result = subprocess.run(command_for(settings, job) + ['--dry-run'], cwd=cwd,
                                env=child_environment(), capture_output=True, text=True, timeout=30)
        if result.returncode:
            raise ValueError(f'{job["source"]}/{job["category"]}: CLI dry-run rejected the plan')
    LOGGER.info('Preflight passed for %s explicitly selected units', len(jobs))
    return jobs


def stream_process(command, cwd, *, timeout=300):
    """Stream bounded lines while enforcing a deadline even when the child is silent."""
    secrets = [value for key, value in os.environ.items() if value and
               re.search(r'TOKEN|PASSWORD|SECRET|FERNET|SQL_ALCHEMY_CONN', key)]
    environment = child_environment()
    process = subprocess.Popen(command, cwd=cwd, env=environment, stdout=subprocess.PIPE,
                               stderr=subprocess.STDOUT, text=True, encoding='utf-8',
                               errors='replace', start_new_session=os.name == 'posix')
    previous_handlers = {}
    if os.name == 'posix' and threading.current_thread() is threading.main_thread():
        def cancelled(signum, frame):
            # Default SIGTERM bypasses finally; convert it into an exception for cleanup.
            raise InterruptedError(f'Crawler task cancelled by signal {signum}')
        for signum in (signal.SIGTERM, signal.SIGINT):
            previous_handlers[signum] = signal.signal(signum, cancelled)
    lines = queue.Queue(maxsize=100)
    stopped = threading.Event()

    def reader():
        try:
            while not stopped.is_set():
                line = process.stdout.readline(16384)
                if not line:
                    break
                while not stopped.is_set():
                    try:
                        lines.put(line, timeout=0.1)
                        break
                    except queue.Full:
                        continue
        finally:
            while not stopped.is_set():
                try:
                    lines.put(None, timeout=0.1)
                    break
                except queue.Full:
                    continue

    thread = threading.Thread(target=reader, daemon=True)
    thread.start()
    deadline, last = time.monotonic() + timeout, ''
    try:
        while True:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise TimeoutError(f'Crawler exceeded {timeout}s; process group terminated')
            try:
                line = lines.get(timeout=min(remaining, 0.2))
            except queue.Empty:
                continue
            if line is None:
                break
            last = line.strip()
            redacted = last
            for value in secrets:
                redacted = redacted.replace(value, '[REDACTED]')
            LOGGER.info('crawler | %s', redacted)
        code = process.wait(timeout=max(0.01, deadline - time.monotonic()))
        if code:
            raise RuntimeError(f'Crawler failed (exit {code}); see streamed task logs')
        try:
            summary = json.loads(last)
        except (ValueError, TypeError) as error:
            raise RuntimeError('Crawler did not return a JSON summary') from error
        if not isinstance(summary, dict) or summary.get('status') != 'success':
            raise RuntimeError('Crawler summary is not success')
        return summary
    finally:
        stopped.set()
        try:
            _stop_process(process)
            thread.join(timeout=2)
            process.stdout.close()
        finally:
            for signum, handler in previous_handlers.items():
                signal.signal(signum, handler)


def _schema(settings):
    # Load the canonical schema without importing crawler packages into Airflow's namespace.
    path = settings.crawler_root / 'common/writer.py'
    spec = importlib.util.spec_from_file_location('_lakehouse_writer_contract', path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module.SCHEMA_FIELDS


def _incremental_contract(crawler_root):
    path = Path(crawler_root) / 'phucanh/src/incremental_state.py'
    spec = importlib.util.spec_from_file_location('_phucanh_incremental_contract', path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def validate_output(job, fields=None, *, crawler_root=None):
    """Validate JSONL; also validate CSV when present in historical paired outputs."""
    repo = Path(crawler_root or os.getenv('LAKEHOUSE_CRAWLERS_ROOT',
                                        str(Path(__file__).resolve().parents[2] / 'crawlers')))
    if fields is None:
        fields = _schema(Settings(repo, Path(job['output_root']), ''))
    root, category = Path(job['output_dir']), job['category']
    paths = [root / f'products_{category}.json', root / f'products_{category}.csv', root / f'_SUCCESS_{category}']
    if not all(path.is_file() for path in (paths[0], paths[2])):
        raise ValueError('Completion marker or expected output file missing')
    if paths[1].exists():
        with paths[1].open('rb') as handle:
            if handle.read(3) != b'\xef\xbb\xbf':
                raise ValueError('CSV must use UTF-8 BOM')
    csv.field_size_limit(16 * 1024 * 1024)
    seen = sqlite3.connect('')  # Temporary disk database; no full-batch ID set in RAM.
    seen.execute('CREATE TABLE seen (identity TEXT PRIMARY KEY)')
    try:
        verified = _validate_rows(job, fields, paths, seen)
        if job.get('crawl_scope') == 'catalog':
            proof_path = root / f'_CATALOG_{category}.json'
            if not proof_path.is_file():
                raise ValueError('Catalog terminal proof missing')
            proof = json.loads(proof_path.read_text(encoding='utf-8'))
            # Termination tokens are emitted per-crawler by the catalog
            # walker: 'api_price_partitions' is fptshop's exhaustive price-range
            # traversal (see fptshop catalog.py) and was missing from this
            # allowlist, so valid fptshop catalog runs were rejected.
            _TERMINATIONS = ('api_empty_page','api_declared_total','html_no_next_link',
                             'grouped_api_total','grouped_api_empty_page','api_price_partitions')
            if (proof.get('source') != job['source'] or proof.get('category') != category or
                    proof.get('batch_id') != job['batch_id'] or proof.get('coverage_complete') is not True or
                    proof.get('records') != verified['records'] or proof.get('delisting_enabled') is not False or
                    type(proof.get('pages')) is not int or proof['pages'] < 0 or
                    proof.get('termination') not in _TERMINATIONS):
                raise ValueError('Catalog proof identity/count/termination mismatch')
            verified.update(output_kind='catalog_snapshot', coverage_complete=True, catalog_proof=str(proof_path))
        if job.get('mode') == 'incremental':
            contract = _incremental_contract(repo)
            expected = contract.run_contract(job['category'], job['listing_url'], 1, job['max_pages'],
                                             job['max_products'], job['detail_refresh_hours'])
            manifest = contract.verify_committed(job['state_path'], job['output_root'], job['output_dir'], expected)
            selected = manifest.get('items_selected')
            if (manifest.get('output_kind') != 'incremental_delta' or type(selected) is not int or
                    not 1 <= selected <= job['max_products'] or verified['records'] > selected or
                    manifest.get('records_emitted') != verified['records'] or
                    manifest.get('coverage_complete') is not False or manifest.get('delisting_enabled') is not False):
                raise ValueError('Incremental manifest counts/coverage flags are invalid')
            verified.update(output_kind='incremental_delta', items_selected=selected, state_path=job['state_path'])
        return verified
    finally:
        seen.close()


def _validate_rows(job, fields, paths, seen):
    count = 0
    with ExitStack() as stack:
        json_file = stack.enter_context(paths[0].open(encoding='utf-8'))
        rows = None
        if paths[1].is_file():
            rows = csv.DictReader(stack.enter_context(paths[1].open(encoding='utf-8-sig', newline='')))
        if rows is not None and rows.fieldnames != fields:
            raise ValueError('CSV header does not match canonical 22 fields')
        for line in json_file:
            record = json.loads(line)
            if (not isinstance(record, dict) or list(record) != fields or record['source'] != job['source']
                    or record['category'] != job['category']):
                raise ValueError('JSONL record has invalid schema/source/category')
            if rows is not None:
                expected = {key: json.dumps(value, ensure_ascii=False, allow_nan=False)
                            if isinstance(value, (list, dict)) else '' if value is None else str(value)
                            for key, value in record.items()}
                if next(rows, None) != expected:
                    raise ValueError('CSV content/count does not match JSONL')
            identity = record.get('product_url') or record.get('item_id')
            if job.get('crawl_scope') == 'catalog' and record.get('item_id') is not None:
                identity = json.dumps([record['item_id'],record.get('sku')],ensure_ascii=True)
            if identity:
                try:
                    seen.execute('INSERT INTO seen VALUES (?)', (str(identity),))
                except sqlite3.IntegrityError as error:
                    raise ValueError('Duplicate product identity in output') from error
            count += 1
        if rows is not None and next(rows, None) is not None:
            raise ValueError('CSV has extra rows')
    if job.get('mode', 'full') == 'full' and count < job['min_records']:
        raise ValueError(f'Output has {count} rows, below minimum {job["min_records"]}')
    return {'records': count, 'output_dir': job['output_dir'], 'marker': str(paths[2])}


def _claim(path, identity):
    path.parent.mkdir(parents=True, exist_ok=True)
    try:
        with path.open('x', encoding='utf-8') as handle:
            json.dump(identity, handle, sort_keys=True)
            handle.flush()
            os.fsync(handle.fileno())
    except FileExistsError:
        # A partial/corrupt ownership file fails closed rather than adopting unknown raw.
        if json.loads(path.read_text(encoding='utf-8')) != identity:
            raise ValueError('Batch collision: different Airflow run or crawl options')


def run_job(settings, job):
    cwd = settings.crawler_root / job['source']
    raw_base, _, claim_base = settings.storage(job['source'])
    ownership = claim_base / job['batch_id']
    claim = ownership / f'{job["category"]}.json'
    root = Path(job['output_dir'])
    marker = root / f'_SUCCESS_{job["category"]}'
    raw = raw_base / f'batch_date={job["ingest_date"]}' / f'run_id={job["batch_id"]}'
    if (root / '_SUCCESS').exists() or (marker.exists() and not claim.exists()):
        raise ValueError('Unowned/legacy finalized batch; use a different run timestamp')
    if raw.exists() and any(raw.iterdir()) and not (ownership / 'run.json').exists():
        raise ValueError('Unowned raw batch; refuse to reuse another run\'s cache')
    _claim(ownership / 'run.json', {'run_id': job['run_id'], 'batch_id': job['batch_id']})
    _claim(claim, job)
    fields = _schema(settings)
    incremental = job.get('mode') == 'incremental'
    replay = marker.exists()
    if replay and not incremental:
        return validate_output(job, fields) | {'reused': True}
    LOGGER.info('Run source=%s category=%s batch=%s cwd=%s', job['source'], job['category'], job['batch_id'], cwd)
    summary = stream_process(command_for(settings, job), cwd, timeout=job.get('unit_timeout_seconds', 300))
    if summary.get('source') != job['source'] or summary.get('category') != job['category']:
        raise ValueError('Crawler summary identity does not match selected unit')
    if incremental:
        if summary.get('mode') != 'incremental' or summary.get('output_kind') != 'incremental_delta':
            raise ValueError('Crawler summary output mode mismatch')
        if replay and (summary.get('replay') is not True or summary.get('metrics', {}).get('http_requests') != 0):
            raise ValueError('Incremental replay must recover/verify ledger without HTTP')
    verified = validate_output(job, fields, crawler_root=settings.crawler_root)
    if summary.get('records_emitted') != verified['records']:
        raise ValueError('Crawler summary count does not match output')
    return verified | {'reused': replay, 'summary': summary}
