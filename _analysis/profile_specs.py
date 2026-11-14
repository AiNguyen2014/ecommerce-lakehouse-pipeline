"""Profile all spec keys across all product JSONL files under data/processed."""
import json
from collections import Counter, defaultdict
from pathlib import Path

root = Path('D:/lakehouse-pipelines/data/processed')


def flat(o, pre=''):
    out = []
    if isinstance(o, dict):
        for k, v in o.items():
            pth = (pre + '/' if pre else '') + str(k)
            if isinstance(v, dict):
                out.extend(flat(v, pth))
            elif isinstance(v, list):
                out.append(pth + '[]')
            else:
                out.append(pth)
    return out


by_source = defaultdict(Counter)
rec_counts = Counter()
null_specs = Counter()
rating_presence = defaultdict(Counter)

files = sorted(root.glob('*/*/*/products_*.json'))
print('files:', len(files))
for p in files:
    src = p.parts[4]
    n = 0
    with open(p, encoding='utf-8') as f:
        for line in f:
            line = line.strip()
            if not line:
                continue
            rec = json.loads(line)
            n += 1
            spec = rec.get('specifications')
            if spec is None:
                null_specs[src] += 1
                rating_presence[src]['rating_null'] += 1
            else:
                for k in flat(spec):
                    by_source[src][k] += 1
                rating_presence[src]['rating_' + ('null' if rec.get('rating') is None else 'present')] += 1
    rec_counts[src] += n

print('record counts by source:', dict(rec_counts))
print('null specifications by source:', dict(null_specs))
print('rating presence:', {k: dict(v) for k, v in rating_presence.items()})

out = open('D:/lakehouse-pipelines/_analysis/spec_keys.txt', 'w', encoding='utf-8')
for src in sorted(by_source):
    out.write(f'===== {src} ({sum(by_source[src].values())} spec leaf values, {rec_counts[src]} records) =====\n')
    for k, c in by_source[src].most_common(120):
        out.write(f'{c:6d}  {k}\n')
    out.write('\n')
out.close()
print('written _analysis/spec_keys.txt')
