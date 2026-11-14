"""Additive batch outbox; existing transfer_units records are never migrated/reset."""
import json
from datetime import datetime, timedelta, timezone
from pathlib import Path
from lakehouse_transfer.ledger import Ledger, utcnow


class DispatchStore:
    def __init__(self, config):
        self.config = config
        self.ledger = Ledger(config.state_path)
        with self.ledger.connect() as db:
            db.execute('''CREATE TABLE IF NOT EXISTS transfer_dispatch_batches (
                manifest_root TEXT PRIMARY KEY, ingest_date TEXT NOT NULL, batch_id TEXT NOT NULL,
                context_json TEXT NOT NULL, metadata_token TEXT NOT NULL, state TEXT NOT NULL,
                run_id TEXT, generation INTEGER NOT NULL DEFAULT 0, last_decision TEXT,
                created_at_utc TEXT NOT NULL, updated_at_utc TEXT NOT NULL,
                UNIQUE(ingest_date,batch_id))''')
            db.execute('''CREATE TABLE IF NOT EXISTS transfer_dispatch_health (
                id INTEGER PRIMARY KEY CHECK(id=1), probe_json TEXT,
                last_ready_at_utc TEXT, last_decision TEXT)''')
            db.execute('INSERT OR IGNORE INTO transfer_dispatch_health(id) VALUES(1)')

    def register(self, context):
        self.config.ensure_ingest_date_allowed(context['ingest_date'])
        root = Path(context['manifest_root'])
        token = json.dumps([(p.stat().st_mtime_ns, p.stat().st_size) if p.exists() else None
                            for p in (root / 'plan.json', root / 'report.json', root / 'units')])
        now = utcnow()
        with self.ledger.connect() as db:
            db.execute('''INSERT INTO transfer_dispatch_batches
                (manifest_root,ingest_date,batch_id,context_json,metadata_token,state,created_at_utc,updated_at_utc)
                VALUES(?,?,?,?,?,'PENDING',?,?) ON CONFLICT(manifest_root) DO UPDATE SET
                state=CASE WHEN metadata_token!=excluded.metadata_token THEN 'PENDING' ELSE state END,
                last_decision=CASE WHEN metadata_token!=excluded.metadata_token THEN NULL ELSE last_decision END,
                metadata_token=excluded.metadata_token,context_json=excluded.context_json''',
                       (context['manifest_root'], context['ingest_date'], context['batch_id'],
                        json.dumps(context), token, now, now))

    def batches(self, limit):
        cutoff = (datetime.now(timezone.utc) - timedelta(hours=1)).isoformat()
        with self.ledger.connect() as db:
            rows = [dict(row) for row in db.execute("""SELECT * FROM transfer_dispatch_batches
                WHERE (state='PENDING' OR run_id IS NOT NULL) AND
                (run_id IS NOT NULL OR last_decision IS NULL OR last_decision!='INVALID_LOCAL' OR updated_at_utc<=?)
                ORDER BY ingest_date,batch_id LIMIT ?""", (cutoff, limit))]
        return [row for row in rows if not self.config.is_excluded_ingest_date(row['ingest_date'])]

    def active(self):
        with self.ledger.connect() as db:
            row = db.execute('SELECT * FROM transfer_dispatch_batches WHERE run_id IS NOT NULL LIMIT 1').fetchone()
            return dict(row) if row else None

    def requeue(self, context):
        self.config.ensure_ingest_date_allowed(context['ingest_date'])
        with self.ledger.connect() as db:
            db.execute("UPDATE transfer_dispatch_batches SET state='PENDING' WHERE manifest_root=?", (context['manifest_root'],))

    def claim(self, row):
        self.config.ensure_ingest_date_allowed(row['ingest_date'])
        with self.ledger.connect() as db:
            db.execute('BEGIN IMMEDIATE')
            active = db.execute('SELECT * FROM transfer_dispatch_batches WHERE run_id IS NOT NULL LIMIT 1').fetchone()
            if active:
                return active['run_id'] if active['manifest_root'] == row['manifest_root'] else None
            generation = db.execute('SELECT generation FROM transfer_dispatch_batches WHERE manifest_root=?', (row['manifest_root'],)).fetchone()[0] + 1
            run_id = f'ozone__{row["ingest_date"]}__{row["batch_id"]}__{generation}'
            db.execute('UPDATE transfer_dispatch_batches SET run_id=?,generation=?,last_decision=?,updated_at_utc=? WHERE manifest_root=?',
                       (run_id, generation, 'CLAIMED', utcnow(), row['manifest_root']))
            return run_id

    def release(self, row, *, complete=False):
        with self.ledger.connect() as db:
            db.execute('UPDATE transfer_dispatch_batches SET run_id=NULL,state=?,updated_at_utc=? WHERE manifest_root=? AND run_id=?',
                       ('COMPLETE' if complete else 'PENDING', utcnow(), row['manifest_root'], row.get('run_id')))

    def decision(self, reason, row=None):
        with self.ledger.connect() as db:
            db.execute('UPDATE transfer_dispatch_health SET last_decision=? WHERE id=1', (reason,))
            if row:
                db.execute('UPDATE transfer_dispatch_batches SET last_decision=?,updated_at_utc=? WHERE manifest_root=?',
                           (reason, utcnow(), row['manifest_root']))

    def record_probe(self, result):
        with self.ledger.connect() as db:
            db.execute('UPDATE transfer_dispatch_health SET probe_json=?,last_ready_at_utc=CASE WHEN ? THEN ? ELSE last_ready_at_utc END WHERE id=1',
                       (json.dumps(result), result['status'] == 'READY', result['checked_at_utc']))

    def backlog(self):
        with self.ledger.connect() as db:
            pending = db.execute("SELECT COUNT(*) FROM transfer_dispatch_batches WHERE state='PENDING'").fetchone()[0]
            committed = db.execute("SELECT COUNT(*),MAX(committed_at_utc) FROM transfer_units WHERE status='COMMITTED'").fetchone()
            health = db.execute('SELECT last_ready_at_utc,last_decision FROM transfer_dispatch_health WHERE id=1').fetchone()
        return self.ledger.backlog() | {'pending_batches': pending, 'committed_units': committed[0],
                'last_successful_transfer': committed[1], 'last_successful_readiness': health[0], 'last_dispatch_decision': health[1]}
