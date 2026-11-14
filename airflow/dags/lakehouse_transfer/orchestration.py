"""Small runtime boundaries shared by main and repair DAGs; no Airflow DB access."""
from datetime import datetime, timezone
import json
import logging

from lakehouse_transfer.ledger import Ledger

LOGGER = logging.getLogger(__name__)


def persist_units(config, units: list) -> list:
    for unit in units:
        config.ensure_ingest_date_allowed(unit['ingest_date'])
    ledger = Ledger(config.state_path)
    refs = []
    for unit in units:
        existing = ledger.get(unit['id'])
        if not unit.get('planning_error') or existing is None:
            ledger.register(unit)
        ref = {'id': unit['id']}
        if unit.get('planning_error'):
            if existing is None:
                ledger.update(unit['id'], 'FAILED', error='ManifestValidationError')
            ref.update(reload_context=unit['reload_context'], source=unit['source'], category=unit['category'])
        refs.append(ref)
    return refs


def transfer_ref(config, ref: dict, *, run_id: str, attempt: int, dry_run: bool, force: bool = False, now=None) -> dict:
    from lakehouse_transfer.publisher import publish_category
    from lakehouse_transfer.s3_client import create_client, safe_error_label
    ledger = Ledger(config.state_path)
    row = ledger.get(ref['id'])
    if row is None:
        raise ValueError('Transfer unit is absent from persistent ledger')
    config.ensure_ingest_date_allowed(row['ingest_date'])
    if not dry_run:
        from lakehouse_transfer.window import allows_start, is_manual_run
        from lakehouse_transfer.readiness import probe, ReadinessConfigurationError
        reason = None
        manual = is_manual_run(run_id)
        if not manual and not allows_start(config, now):
            reason = 'OUTSIDE_WINDOW'
        else:
            readiness = probe(config)
            if readiness['status'] == 'ERROR':
                raise ReadinessConfigurationError(f'Ozone readiness failure: {readiness["reason"]}')
            if readiness['status'] != 'READY':
                reason = 'OZONE_OFFLINE'
        if reason:
            LOGGER.info('TRANSFER_UNIT status=DEFERRED reason=%s unit=%s', reason, ref['id'])
            return {'id': ref['id'], 'status': 'deferred', 'reason': reason,
                    'planned_bytes': row['local_size_bytes'], 'uploaded_bytes': 0, 'duration_seconds': 0}
    client = None
    publication_started = False
    try:
        if ref.get('reload_context'):
            from lakehouse_transfer.manifest_reader import load_batch
            values = load_batch(config, ref['reload_context'], selected=[{'source': ref['source'], 'category': ref['category']}])
            if len(values) != 1:
                raise ValueError('Category no longer has a successful crawler unit manifest')
            ledger.register(values[0])
            row = ledger.get(ref['id'])
        unit = json.loads(row['unit_json'])
        if not dry_run:
            client = create_client(config)
        publication_started = True
        return publish_category(client, config, ledger, unit, run_id=run_id, attempt=attempt,
                                dry_run=dry_run, force=force)
    except Exception as error:
        # Busy writers retain their own status. Every other failure is durable.
        from lakehouse_transfer.ledger import UnitBusy
        if not publication_started and not isinstance(error, UnitBusy):
            try:
                with ledger.lock(ref['id']):
                    ledger.update(ref['id'], 'FAILED', error=safe_error_label(error))
            except UnitBusy:
                pass
        LOGGER.error('transfer_failed unit=%s error=%s', ref['id'], safe_error_label(error))
        # SDK strings can contain signed requests. Expose local errors only.
        label = str(error) if isinstance(error, (ValueError, FileNotFoundError, UnitBusy)) else safe_error_label(error)
        raise RuntimeError(f'Category transfer failed: {label}') from None
    finally:
        if client is not None:
            client.close()


def summarize(config, refs: list, results: list, started_at_utc: str) -> dict:
    ledger = Ledger(config.state_path)
    seconds = max(0, (datetime.now(timezone.utc) - datetime.fromisoformat(started_at_utc)).total_seconds())
    summary = {'planned_units': len(refs), 'transferred_units': 0, 'skipped_units': 0,
               'failed_units': 0, 'deferred_units': 0, 'planned_bytes': 0, 'uploaded_bytes': 0, 'duration_seconds': seconds}
    reasons = {}
    for ref, result in zip(refs, results):
        row = ledger.get(ref['id'])
        summary['planned_bytes'] += row['local_size_bytes'] if row else 0
        if not result:
            summary['failed_units'] += 1
            continue
        status = result['status']
        if status in ('transferred', 'skipped'):
            summary[status + '_units'] += 1
        elif status == 'deferred':
            summary['deferred_units'] += 1
            reason = result.get('reason') or 'UNKNOWN'
            reasons[reason] = reasons.get(reason, 0) + 1
        elif status != 'planned':
            summary['failed_units'] += 1
        summary['uploaded_bytes'] += result['uploaded_bytes']
    summary['deferred_reasons'] = reasons
    summary['throughput_mb_s'] = summary['uploaded_bytes'] / (1024 * 1024 * seconds) if seconds else 0
    summary.update(ledger.backlog())
    LOGGER.info('transfer_summary=%s', summary)
    return summary


def crawler_transfer_event(settings, jobs: list) -> dict | None:
    """Called only after all mapped crawlers and the all_done report collector finish."""
    from lakehouse_transfer.config import TransferConfig
    from lakehouse_transfer.manifest_reader import batch_context, read_json, safe_path
    if not jobs:
        return None
    config = TransferConfig(processed_root=settings.output_root)
    if config.is_excluded_ingest_date(jobs[0]['ingest_date']):
        LOGGER.info('TRANSFER_EVENT status=SKIPPED_EXCLUDED_DATE ingest_date=%s', jobs[0]['ingest_date'])
        return None
    context = batch_context(config, jobs[0])
    root = settings.output_root / '_manifests' / f'ingest_date={jobs[0]["ingest_date"]}' / f'batch={jobs[0]["batch_id"]}'
    report = read_json(safe_path(root / 'report.json', settings.output_root))
    if (report.get('status') not in ('success', 'partial') or report.get('run_id') != jobs[0]['run_id'] or
            report.get('batch_id') != jobs[0]['batch_id']):
        raise ValueError('Crawler report is not finalized for this run')
    if not report.get('successful_units'):
        return None
    return context | {'crawler_run_id': jobs[0]['run_id'], 'dry_run': False, 'force_reupload': False}
