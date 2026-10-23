"""Phuc Anh pilot identity/fingerprints; no site timestamps are watermarks."""
import hashlib
import json
import os
from pathlib import Path
import sqlite3
from contextlib import closing

NAMESPACE = 'phucanh:VN:anonymous-default:laptop:v1'
LISTING_FIELDS = ('product_id', 'product_url', 'name', 'price', 'original_price')


def digest(value):
    return hashlib.sha256(json.dumps(value, sort_keys=True, ensure_ascii=False,
                                     allow_nan=False, separators=(',', ':')).encode('utf-8')).hexdigest()


def identity(product):
    value = product.get('product_id')
    return 'id:' + str(value) if value not in (None, '') else 'url:' + product['product_url']


def listing_fingerprint(product):
    # Listing-only null SKU/brand must not invalidate a previously enriched item.
    return digest({key: product.get(key) for key in LISTING_FIELDS})


def record_fingerprint(record):
    return digest({key: value for key, value in record.items() if key != 'crawler_at'})


def run_contract(category, url, start_page, end_page, max_products, detail_refresh_hours, parse_only=False):
    return {'namespace': NAMESPACE, 'category': category, 'url': url, 'start_page': start_page,
            'end_page': end_page, 'max_products': max_products,
            'detail_refresh_hours': detail_refresh_hours, 'parse_only': parse_only}


def detail_reason(product, previous, now, refresh_seconds):
    if previous is None:
        return 'new'
    if previous['listing_fingerprint'] != listing_fingerprint(product):
        return 'changed'
    if now - previous['detail_at'] >= refresh_seconds:
        return 'refresh'
    return None


def file_digest(path):
    hashed = hashlib.sha256()
    with Path(path).open('rb') as handle:
        for chunk in iter(lambda: handle.read(65536), b''):
            hashed.update(chunk)
    return hashed.hexdigest()


def verify_files(directory, manifest):
    directory = Path(directory)
    if not all((directory / name).is_file() for name in
               ('_SUCCESS_laptop', '_INCREMENTAL_laptop.json', 'products_laptop.json')):
        raise ValueError('Completion marker, sidecar or output file missing')
    published = json.loads((directory / '_INCREMENTAL_laptop.json').read_text(encoding='utf-8'))
    files = [('products_laptop.json', 'json_sha256')]
    if 'csv_sha256' in manifest:
        files.append(('products_laptop.csv', 'csv_sha256'))
    if published != manifest or any(not (directory / name).is_file() or file_digest(directory / name) != manifest[field]
                                   for name, field in files):
        raise ValueError('Finalized incremental output/manifest failed integrity verification')


def verify_committed(state_path, output_base, output_dir, contract):
    """Read-only validation for orchestration; replay CLI performs any recovery."""
    state_path, output_base, output_dir = map(lambda p: Path(p).resolve(), (state_path, output_base, output_dir))
    if not state_path.is_file() or not output_dir.is_relative_to(output_base) or output_dir == output_base:
        raise ValueError('Missing ledger or invalid output scope')
    with closing(sqlite3.connect(state_path.as_uri() + '?mode=ro', uri=True)) as db:
        metadata = dict(db.execute('SELECT name,value FROM meta'))
        if metadata.get('namespace') != NAMESPACE or metadata.get('output_base') != str(output_base):
            raise ValueError('State namespace/output root mismatch')
        row = db.execute('SELECT contract,status,manifest FROM runs WHERE output_dir=?', (str(output_dir),)).fetchone()
        if row is None or row[0] != digest(contract) or row[1] != 'committed' or row[2] is None:
            raise ValueError('Incremental run is not committed under its requested contract')
        manifest = json.loads(row[2])
        if manifest.get('namespace') != NAMESPACE or manifest.get('contract') != row[0]:
            raise ValueError('Incremental manifest identity mismatch')
        if db.execute('SELECT COUNT(*) FROM pending WHERE output_dir=?', (str(output_dir),)).fetchone()[0]:
            raise ValueError('Committed run retains pending items')
    verify_files(output_dir, manifest)
    return manifest


class Ledger:
    """Durable pending candidates, promoted only after verified finalized output.

    Caller holds HostLock throughout. Generation rejects pre-marker retries whose
    baseline was superseded; post-marker recovery completes before any new crawl.
    """
    def __init__(self, path, output_base):
        self.output_base = Path(output_base).resolve()
        path = Path(path)
        path.parent.mkdir(parents=True, exist_ok=True)
        self.db = sqlite3.connect(path)
        self.db.row_factory = sqlite3.Row
        self.db.execute('PRAGMA cache_size=-2048')
        self.db.execute('PRAGMA temp_store=FILE')
        self.db.execute('PRAGMA synchronous=FULL')
        self.db.executescript('''
            CREATE TABLE IF NOT EXISTS meta (name TEXT PRIMARY KEY, value TEXT NOT NULL);
            CREATE TABLE IF NOT EXISTS items (
                key TEXT PRIMARY KEY, listing_fingerprint TEXT NOT NULL, product TEXT NOT NULL,
                record_fingerprint TEXT NOT NULL, detail_at REAL NOT NULL, seen_at REAL NOT NULL);
            CREATE TABLE IF NOT EXISTS runs (
                output_dir TEXT PRIMARY KEY, contract TEXT NOT NULL, generation INTEGER NOT NULL,
                observed_at REAL NOT NULL, status TEXT NOT NULL, manifest TEXT);
            CREATE TABLE IF NOT EXISTS pending (
                output_dir TEXT NOT NULL, key TEXT NOT NULL, listing_fingerprint TEXT NOT NULL,
                product TEXT NOT NULL, record_fingerprint TEXT NOT NULL,
                detail_at REAL NOT NULL, seen_at REAL NOT NULL, PRIMARY KEY(output_dir,key));
        ''')
        with self.db:
            self.db.execute('INSERT OR IGNORE INTO meta VALUES(?,?)', ('namespace', NAMESPACE))
            self.db.execute('INSERT OR IGNORE INTO meta VALUES(?,?)', ('output_base', str(self.output_base)))
            self.db.execute('INSERT OR IGNORE INTO meta VALUES(?,?)', ('generation', '0'))
        metadata = dict(self.db.execute('SELECT name,value FROM meta'))
        if metadata['namespace'] != NAMESPACE or metadata['output_base'] != str(self.output_base):
            self.close()
            raise ValueError('Incremental state belongs to a different namespace/output root')

    def close(self):
        self.db.close()  # Unprepared candidate transactions roll back.

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        self.close()

    def generation(self):
        return int(self.db.execute("SELECT value FROM meta WHERE name='generation'").fetchone()[0])

    def _directory(self, output_dir):
        directory = Path(output_dir).resolve()
        if not directory.is_relative_to(self.output_base) or directory == self.output_base:
            raise ValueError('Batch must be inside its configured output root')
        return str(directory)

    def _run(self, output_dir):
        row = self.db.execute('SELECT * FROM runs WHERE output_dir=?', (self._directory(output_dir),)).fetchone()
        if row is None:
            raise ValueError('Unknown incremental batch')
        return row

    def owns(self, output_dir):
        return self.db.execute('SELECT 1 FROM runs WHERE output_dir=?',
                               (self._directory(output_dir),)).fetchone() is not None

    def begin(self, output_dir, contract, now):
        directory = self._directory(output_dir)
        fingerprint = digest(contract)
        row = self.db.execute('SELECT * FROM runs WHERE output_dir=?', (directory,)).fetchone()
        marker = Path(directory) / '_SUCCESS_laptop'
        if row:
            if row['contract'] != fingerprint:
                raise ValueError('Batch contract changed; use a new batch ID')
            if marker.exists():
                self.commit(directory)
                return {'replay': True, 'observed_at': row['observed_at'],
                        'manifest': json.loads(row['manifest'])}
            if row['status'] == 'committed':
                raise ValueError('Committed output marker is missing; refusing repair by recrawl')
            if row['generation'] != self.generation():
                raise ValueError('Unfinished batch baseline is superseded; use a new batch ID')
            with self.db:
                self.db.execute('DELETE FROM pending WHERE output_dir=?', (directory,))
                self.db.execute('UPDATE runs SET manifest=NULL WHERE output_dir=?', (directory,))
            return {'replay': False, 'observed_at': row['observed_at']}
        if marker.exists() or (Path(directory) / '_SUCCESS').exists():
            raise ValueError('Existing finalized batch is not owned by this ledger')
        with self.db:
            self.db.execute('INSERT INTO runs VALUES(?,?,?,?,?,NULL)',
                            (directory, fingerprint, self.generation(), now, 'pending'))
        return {'replay': False, 'observed_at': now}

    def get(self, product):
        row = self.db.execute('SELECT * FROM items WHERE key=?', (identity(product),)).fetchone()
        if row is None:
            return None
        value = dict(row)
        value['product'] = json.loads(value['product'])
        return value

    def stage(self, output_dir, listing, record, detail_at, *, product=None):
        row = self._run(output_dir)
        if row['status'] != 'pending':
            raise ValueError('Cannot stage into a committed run')
        self.db.execute('INSERT INTO pending VALUES(?,?,?,?,?,?,?)',
                        (row['output_dir'], identity(listing), listing_fingerprint(listing),
                         json.dumps(product if product is not None else listing, ensure_ascii=False, allow_nan=False),
                         record_fingerprint(record), detail_at, row['observed_at']))

    def prepare(self, output_dir, writer, metrics):
        row = self._run(output_dir)
        selected = self.db.execute('SELECT COUNT(*) FROM pending WHERE output_dir=?',
                                   (row['output_dir'],)).fetchone()[0]
        manifest = {'namespace': NAMESPACE, 'output_kind': 'incremental_delta',
                    'contract': row['contract'], 'observed_at': row['observed_at'],
                    'records_emitted': writer.count, 'items_selected': selected,
                    'json_sha256': file_digest(writer.temp_json),
                    'metrics': metrics,
                    'coverage_complete': False, 'delisting_enabled': False}
        path = Path(row['output_dir']) / '_INCREMENTAL_laptop.json'
        temporary = path.with_suffix('.tmp')
        with temporary.open('w', encoding='utf-8', newline='') as handle:
            json.dump(manifest, handle, ensure_ascii=False, allow_nan=False, indent=2)
            handle.write('\n')
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(temporary, path)
        self.db.execute('UPDATE runs SET manifest=? WHERE output_dir=?',
                        (json.dumps(manifest, ensure_ascii=False), row['output_dir']))
        self.db.commit()  # Candidate rows and manifest durable before marker creation.
        return manifest

    def commit(self, output_dir):
        row = self._run(output_dir)
        directory = Path(row['output_dir'])
        if not row['manifest'] or not (directory / '_SUCCESS_laptop').is_file():
            raise ValueError('Cannot commit state before output completion marker')
        manifest = json.loads(row['manifest'])
        verify_files(directory, manifest)
        if row['status'] == 'committed':
            return
        if row['generation'] != self.generation():
            raise ValueError('State baseline changed before commit')
        count = self.db.execute('SELECT COUNT(*) FROM pending WHERE output_dir=?', (row['output_dir'],)).fetchone()[0]
        if count != manifest['items_selected']:
            raise ValueError('Pending item count differs from prepared manifest')
        with self.db:
            self.db.execute('''INSERT OR REPLACE INTO items
                SELECT key,listing_fingerprint,product,record_fingerprint,detail_at,seen_at
                FROM pending WHERE output_dir=?''', (row['output_dir'],))
            self.db.execute("UPDATE runs SET status='committed' WHERE output_dir=?", (row['output_dir'],))
            self.db.execute("UPDATE meta SET value=? WHERE name='generation'", (str(self.generation() + 1),))
            self.db.execute('DELETE FROM pending WHERE output_dir=?', (row['output_dir'],))

    def recover(self):
        rows = self.db.execute("SELECT output_dir FROM runs WHERE status='pending' AND manifest IS NOT NULL ORDER BY rowid")
        for row in rows.fetchall():
            if (Path(row['output_dir']) / '_SUCCESS_laptop').exists():
                self.commit(row['output_dir'])
