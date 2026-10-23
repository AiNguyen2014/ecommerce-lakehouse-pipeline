"""Short SQLite transactions and per-category OS locks, independent of Airflow DB."""
from contextlib import contextmanager
from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import sqlite3

STATUSES = ('DISCOVERED', 'READY', 'UPLOADING', 'UPLOADED', 'VERIFIED', 'COMMITTED', 'FAILED')


def utcnow() -> str:
    return datetime.now(timezone.utc).isoformat()


class UnitBusy(RuntimeError):
    """Another worker owns this category; retry later without touching its state."""


class Ledger:
    def __init__(self, path: Path):
        self.path = Path(path)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        with self.connect() as db:
            db.execute('PRAGMA journal_mode=WAL')
            db.execute('''CREATE TABLE IF NOT EXISTS transfer_units (
                id TEXT PRIMARY KEY, source TEXT NOT NULL, ingest_date TEXT NOT NULL,
                batch_id TEXT NOT NULL, category TEXT NOT NULL,
                local_path TEXT NOT NULL, local_size_bytes INTEGER NOT NULL,
                local_sha256 TEXT NOT NULL, local_mtime_ns INTEGER NOT NULL,
                remote_prefix TEXT NOT NULL, remote_key TEXT NOT NULL, unit_json TEXT NOT NULL,
                status TEXT NOT NULL, attempt_count INTEGER NOT NULL DEFAULT 0,
                last_error_code TEXT, discovered_at_utc TEXT NOT NULL, started_at_utc TEXT,
                uploaded_at_utc TEXT, verified_at_utc TEXT, committed_at_utc TEXT,
                updated_at_utc TEXT NOT NULL, retention_started_at_utc TEXT, local_deleted_at_utc TEXT,
                UNIQUE(source, ingest_date, batch_id, category))''')
            db.execute('CREATE INDEX IF NOT EXISTS transfer_pending ON transfer_units(status, ingest_date)')

    @contextmanager
    def connect(self):
        db = sqlite3.connect(self.path, timeout=30)
        db.row_factory = sqlite3.Row
        db.execute('PRAGMA busy_timeout=30000')
        try:
            with db:
                yield db
        finally:
            db.close()

    def get(self, unit_id: str) -> dict | None:
        with self.connect() as db:
            row = db.execute('SELECT * FROM transfer_units WHERE id=?', (unit_id,)).fetchone()
            return dict(row) if row else None

    def register(self, unit: dict) -> None:
        identity = ('source', 'ingest_date', 'batch_id', 'category', 'local_path', 'local_size_bytes',
                    'local_sha256', 'local_mtime_ns', 'remote_prefix', 'remote_key')
        now = utcnow()
        with self.connect() as db:
            db.execute('BEGIN IMMEDIATE')
            old = db.execute('SELECT * FROM transfer_units WHERE id=?', (unit['id'],)).fetchone()
            if old:
                if json.loads(old['unit_json']).get('planning_error') and old['status'] != 'COMMITTED' and not unit.get('planning_error'):
                    columns = (*identity, 'unit_json', 'status', 'last_error_code', 'updated_at_utc')
                    values = (*(unit[key] for key in identity), json.dumps(unit), 'READY', None, now, unit['id'])
                    db.execute(f'UPDATE transfer_units SET {",".join(key + "=?" for key in columns)} WHERE id=?', values)
                    return
                if any(old[key] != unit[key] for key in identity):
                    raise ValueError('Ledger/source identity conflict; use a new crawler batch')
                return
            columns = ('id', *identity, 'unit_json', 'status', 'discovered_at_utc', 'updated_at_utc')
            values = (unit['id'], *(unit[key] for key in identity), json.dumps(unit), 'READY', now, now)
            db.execute(f'INSERT INTO transfer_units ({",".join(columns)}) VALUES ({",".join("?" for _ in columns)})', values)

    def update(self, unit_id: str, status: str, *, error: str | None = None, start: bool = False) -> None:
        if status not in STATUSES:
            raise ValueError('Unknown transfer state')
        timestamp = {'UPLOADING': 'started_at_utc', 'UPLOADED': 'uploaded_at_utc',
                     'VERIFIED': 'verified_at_utc', 'COMMITTED': 'committed_at_utc'}.get(status)
        assignments = 'status=?,last_error_code=?,updated_at_utc=?'
        now = utcnow()
        values = [status, error, now]
        if timestamp:
            assignments += f',{timestamp}=?'
            values.append(now)
        if start:
            assignments += ',attempt_count=attempt_count+1'
        with self.connect() as db:
            db.execute(f'UPDATE transfer_units SET {assignments} WHERE id=?', (*values, unit_id))

    def rows(self, *, pending_only: bool = False, limit: int | None = None) -> list:
        with self.connect() as db:
            query = 'SELECT * FROM transfer_units'
            if pending_only:
                query += " WHERE status != 'COMMITTED'"
            query += ' ORDER BY updated_at_utc,id' if pending_only else ' ORDER BY ingest_date,id'
            if limit is not None:
                if type(limit) is not int or limit < 1:
                    raise ValueError('Ledger query limit must be positive')
                return [dict(row) for row in db.execute(query + ' LIMIT ?', (limit,))]
            return [dict(row) for row in db.execute(query)]

    def backlog(self) -> dict:
        with self.connect() as db:
            row = db.execute("SELECT COUNT(*),MIN(discovered_at_utc) FROM transfer_units WHERE status != 'COMMITTED'").fetchone()
        age = max(0, (datetime.now(timezone.utc) - datetime.fromisoformat(row[1])).total_seconds()) if row[1] else 0
        return {'backlog_units': row[0], 'oldest_pending_age_seconds': age}

    def retention_receipt(self, unit_id: str, *, done: bool = False) -> None:
        column = 'local_deleted_at_utc' if done else 'retention_started_at_utc'
        with self.connect() as db:
            db.execute(f'UPDATE transfer_units SET {column}=?,updated_at_utc=? WHERE id=?', (utcnow(), utcnow(), unit_id))

    @contextmanager
    def lock(self, unit_id: str):
        """Kernel-released lock on process death; no DB transaction during S3 I/O."""
        directory = self.path.parent / 'locks'
        directory.mkdir(exist_ok=True)
        path = directory / (hashlib.sha256(unit_id.encode()).hexdigest() + '.lock')
        with path.open('a+b') as handle:
            if path.stat().st_size == 0:
                handle.write(b'0')
                handle.flush()
            handle.seek(0)
            try:
                if os.name == 'nt':
                    import msvcrt
                    msvcrt.locking(handle.fileno(), msvcrt.LK_NBLCK, 1)
                else:
                    import fcntl
                    fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except OSError:
                raise UnitBusy('Category is owned by another transfer/retention worker') from None
            try:
                yield
            finally:
                handle.seek(0)
                if os.name == 'nt':
                    msvcrt.locking(handle.fileno(), msvcrt.LK_UNLCK, 1)
                else:
                    fcntl.flock(handle, fcntl.LOCK_UN)
