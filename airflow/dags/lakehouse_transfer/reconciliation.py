"""Bounded manifest date partitions plus indexed durable pending work; no product glob."""
from datetime import datetime, timedelta, timezone
import json

from lakehouse_transfer.ledger import Ledger
from lakehouse_transfer.manifest_reader import batch_context, safe_path
from lakehouse_transfer.planner import plan_batch


def reconciliation_units(config, *, now: datetime | None = None, audit_committed: bool = False) -> list:
    now = now or datetime.now(timezone.utc)
    ledger = Ledger(config.state_path)
    rows = ledger.rows(pending_only=True, limit=config.reconcile_limit)
    units = {
        row['id']: json.loads(row['unit_json'])
        for row in rows
        if row['status'] != 'COMMITTED' and not config.is_excluded_ingest_date(row['ingest_date'])
    }
    # Only metadata in a fixed set of date directories is inspected, regardless of history size.
    committed = set()
    if not audit_committed:
        # Query only recent commits; historical commits do not enter the hot path.
        cutoff = (now.date() - timedelta(days=config.lookback_days - 1)).isoformat()
        with ledger.connect() as db:
            committed = {row[0] for row in db.execute("SELECT id FROM transfer_units WHERE status='COMMITTED' AND ingest_date>=?", (cutoff,))}
    for offset in range(config.lookback_days):
        day = (now.date() - timedelta(days=offset)).isoformat()
        if config.is_excluded_ingest_date(day):
            continue
        directory = safe_path(config.processed_root / '_manifests' / f'ingest_date={day}', config.processed_root)
        if not directory.is_dir():
            continue
        for plan in sorted(directory.glob('batch=*/plan.json')):
            context = batch_context(config, {'ingest_date': day, 'batch_id': plan.parent.name[6:]})
            for unit in plan_batch(config, context, skip_ids=committed):
                if not unit.get('planning_error'):
                    ledger.register(unit)  # Persist legacy mtime once before another cycle.
                units[unit['id']] = unit
    return list(units.values())[:config.reconcile_limit]
