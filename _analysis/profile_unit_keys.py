"""Per (source, category) spec-key frequency, plus per-source rating semantics sample."""
import json
from collections import Counter, defaultdict
from pathlib import Path

root = Path('D:/lakehouse-pipelines/data/processed')

by_unit = defaultdict(Counter)
unit_records = Counter()
for p in sorted(root.glob('*/*/*/products_*.json')):
    src = p.parts[4]
    cat = p.name[len('products_'):-5]
    n = 0
    for line in open(p, encoding='utf-8'):
        line = line.strip()
        if not line:
            continue
        rec = json.loads(line)
        n += 1
        spec = rec.get('specifications')
        if isinstance(spec, dict):
            for k in spec:
                by_unit[(src, cat)][k] += 1
        unit_records[(src, cat)] += n

out = []
for (src, cat) in sorted(by_unit):
    out.append(f'===== {src} / {cat}  ({unit_records[(src, cat)]} records, {len(by_unit[(src, cat)])} keys) =====')
    for k, c in by_unit[(src, cat)].most_common(80):
        out.append(f'{c:6d}  {k}')
    out.append('')
Path('D:/lakehouse-pipelines/_analysis/unit_keys.txt').write_text('\n'.join(out), encoding='utf-8')
print('units:', len(by_unit), '-> unit_keys.txt')
