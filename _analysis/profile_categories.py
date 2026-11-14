"""Per-category key map for cellphones; structural check for fptshop and phongvu."""
import json
from collections import Counter, defaultdict
from pathlib import Path

root = Path('D:/lakehouse-pipelines/data/processed')

# 1) cellphones: key frequency per category (exclude generic site-noise keys by count later)
cat_keys = defaultdict(Counter)
cat_samples = {}
for p in sorted(root.glob('cellphones/*/*/products_*.json')):
    cat = p.name[len('products_'):-5]
    for line in open(p, encoding='utf-8'):
        line = line.strip()
        if not line:
            continue
        rec = json.loads(line)
        spec = rec.get('specifications')
        if not isinstance(spec, dict):
            continue
        for k, v in spec.items():
            cat_keys[cat][k] += 1
            key = (cat, k)
            if key not in cat_samples and isinstance(v, str) and v.strip() and len(v.strip()) < 80:
                cat_samples[key] = v.strip()

out = []
for cat in sorted(cat_keys):
    n = sum(1 for _ in open(sorted(root.glob(f'cellphones/*/*/products_{cat}.json'))[0], encoding='utf-8'))
    out.append(f'===== cellphones/{cat} ({n} records in first file, {len(cat_keys[cat])} keys total) =====')
    for k, c in sorted(cat_keys[cat].items(), key=lambda x: -x[1])[:45]:
        out.append(f'{c:7d}  {k!r}  e.g. {cat_samples.get((cat, k), "")!r}')
    out.append('')
Path('D:/lakehouse-pipelines/_analysis/cellphones_cat_keys.txt').write_text('\n'.join(out), encoding='utf-8')
print('cellphones categories:', sorted(cat_keys))

# 2) fptshop: check for nested dicts and top-level key population
nested = Counter()
fpt_top = Counter()
for p in sorted(root.glob('fptshop/*/*/products_*.json')):
    for line in open(p, encoding='utf-8'):
        line = line.strip()
        if not line:
            continue
        rec = json.loads(line)
        spec = rec.get('specifications')
        if not isinstance(spec, dict):
            nested['non-dict'] += 1
            continue
        for k, v in spec.items():
            fpt_top[k] += 1
            if isinstance(v, dict):
                nested[k] += 1
print('fptshop nested-dict keys:', dict(nested))
print('fptshop top keys:', len(fpt_top))

# 3) phongvu: verify parent_product_id-only
pv_keys = Counter()
for p in sorted(root.glob('phongvu/*/*/products_*.json')):
    for line in open(p, encoding='utf-8'):
        line = line.strip()
        if not line:
            continue
        spec = json.loads(line).get('specifications')
        if isinstance(spec, dict):
            pv_keys[tuple(sorted(spec.keys()))] += 1
print('phongvu spec-key combinations (top 8):')
for k, c in pv_keys.most_common(8):
    print(' ', c, k)

# 4) sample product names per fptshop category for the name-grammar
for p in sorted(root.glob('fptshop/*/*/products_laptops.json')):
    recs = [json.loads(l) for l in open(p, encoding='utf-8') if l.strip()][:6]
    print('fptshop/laptops names:')
    for r in recs:
        print('   ', r['product_name'])
    break
for p in sorted(root.glob('fptshop/*/*/products_gaming_devices.json')):
    recs = [json.loads(l) for l in open(p, encoding='utf-8') if l.strip()][:4]
    print('fptshop/gaming_devices names:')
    for r in recs:
        print('   ', r['product_name'])
    break
