"""At-least-once durable batch dispatch with no waiting task and no offline mapping."""
from datetime import datetime, timedelta, timezone
import json
import logging
from pathlib import Path

from lakehouse_transfer.dispatch_store import DispatchStore
from lakehouse_transfer.ledger import UnitBusy
from lakehouse_transfer.manifest_reader import batch_context, safe_path
from lakehouse_transfer.planner import plan_batch
from lakehouse_transfer.orchestration import persist_units
from lakehouse_transfer.readiness import probe, ReadinessConfigurationError
from lakehouse_transfer.window import allows_start, is_manual_run

LOGGER = logging.getLogger(__name__)
DAG_ID = 'lakehouse_transfer_batch'


def register_recovery(config, store, now):
    # Old pending ledger work survives even after the bounded manifest window passes.
    with store.ledger.connect() as db:
        identities = db.execute("""SELECT u.ingest_date,u.batch_id FROM transfer_units u
            LEFT JOIN transfer_dispatch_batches b ON b.ingest_date=u.ingest_date AND b.batch_id=u.batch_id
            WHERE u.status!='COMMITTED' AND (b.manifest_root IS NULL OR b.state='COMPLETE')
            GROUP BY u.ingest_date,u.batch_id ORDER BY u.ingest_date,u.batch_id LIMIT ?""", (config.reconcile_limit,)).fetchall()
    contexts = [batch_context(config, dict(row)) for row in identities
                if not config.is_excluded_ingest_date(row['ingest_date'])]
    for context in contexts:
        store.register(context)
        store.requeue(context)
    contexts = []
    for offset in range(config.lookback_days):
        day = (now.date() - timedelta(days=offset)).isoformat()
        if config.is_excluded_ingest_date(day):
            continue
        directory = safe_path(config.processed_root / '_manifests' / f'ingest_date={day}', config.processed_root)
        if directory.is_dir():
            for plan in sorted(directory.glob('batch=*/plan.json')):
                contexts.append(batch_context(config, {'ingest_date': day, 'batch_id': plan.parent.name[6:]}))
    for context in contexts:
        store.register(context)


def pending_units(config, store, context):
    config.ensure_ingest_date_allowed(context['ingest_date'])
    with store.ledger.connect() as db:
        committed = {row[0] for row in db.execute("SELECT id FROM transfer_units WHERE ingest_date=? AND batch_id=? AND status='COMMITTED'", (context['ingest_date'], context['batch_id']))}
    units = plan_batch(config, context, skip_ids=committed)
    persist_units(config, units)
    valid = [unit for unit in units if not unit.get('planning_error')]
    if len(valid) != len(units):
        LOGGER.error('TRANSFER_DISPATCH status=INVALID_LOCAL batch_id=%s invalid_units=%s', context['batch_id'], len(units) - len(valid))
    return valid, len(units) - len(valid)


def dispatch(config, ti, *, event=None, recover=False, now=None, readiness_probe=None, preview=False):
    """Return zero/one mapped TriggerDagRunOperator kwargs, never category maps.

    SDK run-state queries are outside SQLite transactions. A short OS dispatch
    lock serializes event/reconcile claims, while category locks remain independent.
    An unacknowledged claim is retried with the same run ID, including after crash.
    """
    now = now or datetime.now(timezone.utc)
    if event:
        config.ensure_ingest_date_allowed(event['ingest_date'])
    store = DispatchStore(config)
    if event:
        context = batch_context(config, event)
        store.register(context)  # Durable before local planning or any network request.
        pending_units(config, store, context)  # New crawler hashes are reused; no Ozone access.
    if recover:
        register_recovery(config, store, now)

    def deferred(reason, row=None):
        store.decision(reason, row)
        outcome = 'DEFERRED_OFFLINE' if reason == 'OZONE_OFFLINE' else 'DEFERRED'
        LOGGER.info('TRANSFER_DISPATCH status=DEFERRED outcome=%s reason=%s batch_id=%s backlog=%s', outcome, reason,
                    row['batch_id'] if row else None, store.backlog())
        return []

    if not allows_start(config, now):
        return deferred('OUTSIDE_WINDOW')
    try:
        with store.ledger.lock('ozone-dispatch-control'):
            active = store.active()
            if active:
                exists = ti.get_dr_count(dag_id=DAG_ID, run_ids=[active['run_id']])
                if exists:
                    state = ti.get_dagrun_state(dag_id=DAG_ID, run_id=active['run_id'])
                    if state in ('queued', 'running'):
                        return deferred('ALREADY_RUNNING', active)
                    # Terminal run may have failed before producing any task XCom.
                    # Ledger state, not a success boolean, determines remaining work.
                    store.release(active)
                    active = None
            if ti.get_dr_count(dag_id=DAG_ID, states=['queued', 'running']):
                return deferred('ALREADY_RUNNING')  # Includes manually submitted runs.
            result = (readiness_probe or probe)(config)
            store.record_probe(result)
            if result['status'] == 'ERROR':
                store.decision(result['reason'])
                raise ReadinessConfigurationError(f'Ozone readiness configuration/authorization failure: {result["reason"]}')
            if result['status'] != 'READY':
                return deferred('OZONE_OFFLINE')
            candidates = [active] if active else store.batches(config.dispatch_limit)
            for row in candidates:
                context = json.loads(row['context_json'])
                try:
                    units, invalid = pending_units(config, store, context)
                except (ValueError, OSError, KeyError, TypeError):
                    if row.get('run_id'):
                        store.release(row)
                    store.decision('INVALID_LOCAL', row)
                    LOGGER.error('TRANSFER_DISPATCH status=INVALID_LOCAL batch_id=%s', row['batch_id'])
                    continue
                if not units:
                    if invalid and row.get('run_id'):
                        store.release(row)
                    if invalid:
                        store.decision('INVALID_LOCAL', row)
                    if not invalid:
                        # No uncommitted successful units. Metadata token changes
                        # reactivate this row when a late crawler unit is published.
                        store.release(row, complete=True)
                        with store.ledger.connect() as db:
                            db.execute("UPDATE transfer_dispatch_batches SET state='COMPLETE' WHERE manifest_root=? AND run_id IS NULL", (row['manifest_root'],))
                    continue
                if preview:
                    store.decision('DRY_RUN', row)
                    LOGGER.info('TRANSFER_DISPATCH status=DRY_RUN batch_id=%s eligible_units=%s', row['batch_id'], len(units))
                    return []
                run_id = store.claim(row)
                if not run_id:
                    return deferred('ALREADY_CLAIMED', row)
                # Only unresolved valid categories; existing commits never enter a normal replay.
                conf = context | {'units': [{'source': unit['source'], 'category': unit['category']} for unit in units],
                                  'dry_run': False, 'force_reupload': False}
                store.decision('CLAIMED', row)
                LOGGER.info('TRANSFER_DISPATCH status=CLAIMED batch_id=%s run_id=%s units=%s', row['batch_id'], run_id, len(units))
                return [{'trigger_run_id': run_id, 'conf': conf}]
            return deferred('NO_ELIGIBLE_WORK')
    except UnitBusy:
        return deferred('ALREADY_DISPATCHING')


def note_triggered(config, ti):
    store = DispatchStore(config)
    row = store.active()
    if row and ti.get_dr_count(dag_id=DAG_ID, run_ids=[row['run_id']]):
        store.decision('TRIGGERED', row)
        LOGGER.info('TRANSFER_DISPATCH status=TRIGGERED batch_id=%s run_id=%s', row['batch_id'], row['run_id'])


def batch_ready(config, context, *, dry_run=False, now=None, run_id=None):
    """Gate scheduled runs; manual runs always materialize the unit map.

    Scheduled runs keep the original policy: outside the window, or with Ozone
    offline, they stay deferred (empty map). Manual runs bypass both gates;
    units then defer per category inside the mapped task with a visible
    reason, so the run never ends as a silent all-skipped map.
    """
    config.ensure_ingest_date_allowed(context['ingest_date'])
    if dry_run:
        return True
    store = DispatchStore(config)
    store.register(context)
    manual = is_manual_run(run_id)
    if not manual and not allows_start(config, now):
        store.decision('OUTSIDE_WINDOW')
        LOGGER.info('TRANSFER_DISPATCH status=DEFERRED reason=OUTSIDE_WINDOW batch_id=%s', context['batch_id'])
        return False
    result = probe(config)
    store.record_probe(result)
    if result['status'] == 'ERROR':
        raise ReadinessConfigurationError(f'Ozone readiness failure: {result["reason"]}')
    if result['status'] != 'READY' and not manual:
        store.decision('OZONE_OFFLINE')
        LOGGER.info('TRANSFER_DISPATCH status=DEFERRED reason=OZONE_OFFLINE batch_id=%s', context['batch_id'])
        return False
    return True
