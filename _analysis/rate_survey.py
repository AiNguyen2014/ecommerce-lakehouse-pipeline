"""Rating + review_count semantics per source, plus remaining category value samples."""
import json
from collections import Counter, defaultdict
from pathlib import Path

root = Path('D:/lakehouse-pipelines/data/processed')

# rating vs review_count correlation per source
rating_bands = defaultdict(Counter)
for p in sorted(root.glob('*/*/*/products_*.json')):
    src = p.parts[4]
    for line in open(p, encoding='utf-8'):
        line = line.strip()
        if not line:
            continue
        rec = json.loads(line)
        r, rc = rec.get('rating'), rec.get('review_count')
        if isinstance(r, (int, float)):
            rating_bands[src][f'{r}'] += 1
        else:
            rating_bands[src][f'<{r}>'] += 1

print('================ RATING DISTRIBUTIONS ================')
for src in sorted(rating_bands):
    top = rating_bands[src].most_common(12)
    tot = sum(c for _, c in top)
    print(f'\n{src} (total non-empty bands shown, sum={tot}):')
    for val, c in top:
        print(f'   rating={val:8s}  count={c}')

# remaining category samples
def sample(src, cat, n=2, keys=None):
    files = sorted(root.glob(f'{src}/*/*/products_{cat}.json'))
    if not files:
        print(f'!! no {src}/{cat}'); return
    for line in open(files[0], encoding='utf-8')[:n] if False else open(files[0], encoding='utf-8'):
        pass
    recs = []
    with open(files[0], encoding='utf-8') as f:
        for line in f:
            if line.strip():
                recs.append(json.loads(line))
            if len(recs) >= n:
                break
    for r in recs:
        print(f'\n--- {src}/{cat}: {r["product_name"]!r}')
        sp = r.get('specifications') or {}
        for k, v in sp.items():
            if keys and k not in keys:
                continue
            print(f'   {k!r}: {str(v)[:90]!r}')
        print('   rating', r.get('rating'), 'rev', r.get('review_count'), 'brand', r.get('brand'))

sample('hoanghamobile', 'audio_devices', 2)
sample('hoanghamobile', 'smart_home', 1)
sample('phucanh', 'networking_devices', 1)
sample('phucanh', 'projectors', 1)
sample('cellphones', 'televisions', 2)
sample('fptshop', 'cameras', 1)
sample('fptshop', 'smart_home', 1)
sample('thuancomputer', 'cpus', 2)
sample('thuancomputer', 'computer_cases', 1)
sample('thuancomputer', 'cpu_coolers', 1)
