"""Read-only spec-key inventory for a source/category.

Given a source and a category, it scans the most recent Bronze file and
prints: the record count, the distinct values of the record-level
``category`` field, the most frequent specification keys, and sample values
for the keys you name. Use it to design a mapping before writing one — it
answers "what keys and shapes does this source actually carry?".

Run with::

    python silver-pilot/silver/audit/key_inventory.py <source> <category> [key ...]

Example::

    python silver-pilot/silver/audit/key_inventory.py thuancomputer cpus \
        "Số nhân" "Socket" "Tần số xung nhịp"

It reads only; it writes nothing and touches no published table.
"""
from __future__ import annotations

import collections
import glob
import json
import sys
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[3]
PROCESSED = REPO_ROOT / 'data' / 'processed'


def _latest(source: str, category: str) -> Path | None:
    pattern = str(PROCESSED / source / 'ingest_date=*' / 'batch=*' /
                  ('products_%s.json' % category))
    files = sorted(glob.glob(pattern))
    return Path(files[-1]) if files else None


def _iter_records(path: Path):
    with open(path, encoding='utf-8') as handle:
        for line in handle:
            line = line.strip()
            if not line:
                continue
            yield json.loads(line)


def main(argv: list) -> int:
    if len(argv) < 3:
        print('usage: key_inventory.py <source> <category> [key ...]')
        return 2
    source, category = argv[1], argv[2]
    wanted = [k.casefold() for k in argv[3:]]

    path = _latest(source, category)
    if path is None:
        print('no Bronze file for %s/%s' % (source, category))
        return 1

    key_counts = collections.Counter()
    category_values = collections.Counter()
    samples = collections.defaultdict(collections.Counter)
    total = 0

    for record in _iter_records(path):
        total += 1
        category_values[str(record.get('category'))] += 1
        spec = record.get('specifications')
        if not isinstance(spec, dict):
            continue
        for key, value in spec.items():
            if value in (None, '', [], {}):
                continue
            key_counts[str(key)] += 1
            for want in wanted:
                if str(key).casefold() == want and len(samples[key]) < 8:
                    samples[key][repr(value)[:80]] += 1

    print('file: %s' % path)
    print('records: %d' % total)
    print('\nrecord-level category field values:')
    for value, count in category_values.most_common():
        print('  %-30s %d' % (value, count))

    print('\nspecification keys (most frequent):')
    for key, count in key_counts.most_common(40):
        print('  %4d  %s' % (count, key))

    if wanted:
        print('\nsample values for requested keys:')
        for key in key_counts:
            if key.casefold() in wanted:
                print('  %s:' % key)
                for sample, count in samples[key].most_common(8):
                    print('      %s' % sample)
    return 0


if __name__ == '__main__':
    raise SystemExit(main(sys.argv))
