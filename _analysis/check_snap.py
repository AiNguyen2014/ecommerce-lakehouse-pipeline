import json
from pathlib import Path
from collections import Counter

c = json.load(open(Path(r'D:/lakehouse-pipelines/.worktrees/silver-semantic-vnext/silver-pilot/silver/v2/config/silver_release_candidate.json'), encoding='utf-8'))
snap = {s['file_id']: s for s in c['snapshot']}
root = Path('D:/lakehouse-pipelines')
in_snap = set(s['path'] for s in snap.values())
allf = set(str(p.relative_to(root)).replace('\\', '/') for p in (root / 'data/processed').rglob('products_*.json'))
missing = sorted(allf - in_snap)
print('total product files:', len(allf), '| in snapshot:', len(allf & set(in_snap)), '| missing:', len(missing))
print('missing by source:', dict(Counter(m.split('/')[1] for m in missing)))
print('missing by source/date/batch/category:')
by = Counter((m.split('/')[0], m.split('/')[2], m.split('/')[4], m.split('/')[5].replace('.json', '')) for m in missing)
for k in sorted(by):
    print(' ', k, by[k])
print()
print('sample missing:')
for m in missing[:20]:
    print(' ', m)
# manifest presence for a sample
print()
mf = set(str(p.relative_to(root)).replace('\\', '/') for p in (root / 'data/processed').rglob('_manifest*.json'))
print('manifest-ish files:', len(mf))
for m in list(mf)[:8]:
    print(' ', m)
