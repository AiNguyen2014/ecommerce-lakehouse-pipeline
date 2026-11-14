"""For each products_*.json missing from the snapshot, check manifest + success marker presence."""
import json
from pathlib import Path

root = Path('D:/lakehouse-pipelines')
c = json.load(open(root / '.worktrees/silver-semantic-vnext/silver-pilot/silver/v2/config/silver_release_candidate.json', encoding='utf-8'))
in_snap = set(s['path'] for s in c['snapshot'])
allf = sorted(str(p.relative_to(root)).replace('\\', '/') for p in (root / 'data/processed').rglob('products_*.json'))
missing = [m for m in allf if m not in in_snap]
print('missing files:', len(missing))

from collections import Counter
status = Counter()
problems = []
for m in missing:
    parts = m.split('/')
    # m = data/processed/SOURCE/ingest_date=D/batch=B/products_X.json
    source, datepart, batchpart, fname = parts[2], parts[3], parts[4], parts[5]
    date, batch = datepart.split('=')[1], batchpart.split('=')[1]
    cat = fname[len('products_'):-5]
    unit = f'{source}__{cat}'
    manifest = root / 'data/processed/_manifests' / f'ingest_date={date}' / f'batch={batch}' / 'units' / f'{unit}.json'
    marker = root / 'data/processed' / source / f'ingest_date={date}' / f'batch={batch}' / f'_SUCCESS_{cat}'
    mexists = manifest.exists()
    kexists = marker.exists()
    entry = None
    if mexists:
        entry = json.loads(manifest.read_text(encoding='utf-8'))
    status[('manifest' if mexists else 'no-manifest', 'marker' if kexists else 'no-marker')] += 1
    if entry is not None:
        if entry.get('status') != 'success':
            problems.append((m, 'status=' + str(entry.get('status'))))
        dl = entry.get('jsonl') or {}
        recs = entry.get('records')
        if recs is None:
            problems.append((m, 'no records'))
        elif dl.get('path') and root / 'data/processed' / dl['path'] != root / m:
            problems.append((m, 'jsonl path mismatch: ' + dl.get('path', '')))
        elif dl.get('path') and entry.get('sha256') is None:
            pass

for k, v in sorted(status.items()):
    print(k, v)
print('problems:', len(problems))
for p in problems[:15]:
    print(' ', p)
# inspect one sample manifest
sample = missing[0]
parts = sample.split('/')
unit = f'{parts[2]}__{parts[5][len("products_"):-5]}'
mp = root / 'data/processed/_manifests' / f'ingest_date={parts[3][3:]}' / f'batch={parts[4][3:]}' / 'units' / f'{unit}.json'
print('\nsample manifest:', mp)
print(json.dumps(json.loads(mp.read_text(encoding='utf-8')), indent=1)[:1500])
