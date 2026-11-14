"""Verify JSONL structure per source and collect name samples for phongvu/fptshop parsing."""
import json
from pathlib import Path

root = Path('D:/lakehouse-pipelines/data/processed')

# 1) confirm every products_*.json is line-delimited objects
bad = []
total_lines = 0
for p in sorted(root.glob('*/*/*/products_*.json')):
    with open(p, encoding='utf-8') as f:
        for i, line in enumerate(f):
            s = line.strip()
            if not s:
                continue
            total_lines += 1
            try:
                obj = json.loads(s)
                if not isinstance(obj, dict):
                    bad.append((str(p), i, 'not-dict'))
            except Exception as e:
                bad.append((str(p), i, repr(e)[:60]))
print('total non-empty lines:', total_lines, '| malformed:', len(bad))
for b in bad[:10]:
    print('  ', b)

# 2) phongvu name grammar samples (needs cpu/ram/storage/os parsing from name)
print('\n========== PHONGVU NAME SAMPLES ==========', flush=True)
pv = {}
for p in sorted(root.glob('phongvu/*/*/products_*.json')):
    cat = p.name[len('products_'):-5]
    if cat in pv:
        continue
    recs = []
    with open(p, encoding='utf-8') as f:
        for line in f:
            if line.strip():
                recs.append(json.loads(line))
            if len(recs) >= 4:
                break
    pv[cat] = recs
for cat in ('laptop', 'pc', 'mobile_devices_and_tablets', 'monitor'):
    for r in pv.get(cat, [])[:4]:
        print(f'  [{cat}] {r["product_name"]!r}')

print('\n========== FPTSHOP NAME SAMPLES ==========', flush=True)
fp = {}
for p in sorted(root.glob('fptshop/*/*/products_*.json')):
    cat = p.name[len('products_'):-5]
    if cat in fp:
        continue
    recs = []
    with open(p, encoding='utf-8') as f:
        for line in f:
            if line.strip():
                recs.append(json.loads(line))
            if len(recs) >= 4:
                break
    fp[cat] = recs
for cat in sorted(fp):
    for r in fp[cat][:3]:
        print(f'  [{cat}] {r["product_name"]!r}')
