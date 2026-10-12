"""Disk-backed work queues and dedup, bounded SQLite cache, one row at a time."""
import json
import sqlite3
from pathlib import Path


class DiskQueue:
    def __init__(self, path):
        self.path = Path(path)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self.connection = sqlite3.connect(str(path))
        self.operations = 0
        self.connection.execute('PRAGMA cache_size=-2048')
        self.connection.execute('PRAGMA temp_store=FILE')
        self.connection.executescript('''
            CREATE TABLE IF NOT EXISTS jobs (
                kind TEXT NOT NULL, key TEXT NOT NULL, payload TEXT NOT NULL,
                done INTEGER NOT NULL DEFAULT 0, PRIMARY KEY(kind,key));
            CREATE TABLE IF NOT EXISTS checkpoints (name TEXT PRIMARY KEY, value TEXT);
            CREATE INDEX IF NOT EXISTS pending_jobs ON jobs(kind,done);
        ''')

    def add(self, kind, key, payload):
        cursor = self.connection.execute('INSERT OR IGNORE INTO jobs(kind,key,payload) VALUES(?,?,?)',
                                         (kind, key, json.dumps(payload, ensure_ascii=False)))
        self._commit_batch()
        return cursor.rowcount == 1

    def next(self, kind):
        row = self.connection.execute('SELECT key,payload FROM jobs WHERE kind=? AND done=0 ORDER BY rowid LIMIT 1', (kind,)).fetchone()
        return (row[0], json.loads(row[1])) if row else None

    def done(self, kind, key):
        self.connection.execute('UPDATE jobs SET done=1 WHERE kind=? AND key=?', (kind, key))
        self._commit_batch()

    def checkpoint(self, name, value):
        self.connection.execute('INSERT OR REPLACE INTO checkpoints VALUES(?,?)', (name, json.dumps(value)))
        self.connection.commit()

    def close(self):
        self.connection.commit()
        self.connection.close()

    def _commit_batch(self):
        self.operations += 1
        if self.operations % 200 == 0:
            self.connection.commit()

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        self.close()
