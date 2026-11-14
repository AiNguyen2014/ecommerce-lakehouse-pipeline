import json
from pathlib import Path

c = json.load(open(Path(r'D:/lakehouse-pipelines/.worktrees/silver-semantic-vnext/silver-pilot/silver/v2/config/silver_release_candidate.json'), encoding='utf-8'))
in_snap = set(s['path'] for s in c['snapshot'])
root = Path('D:/lakehouse-pipelines')
allf = set(str(p.relative_to(root)).replace('\\', '/') for p in (root / 'data/processed').rglob('products_*.json'))
missing = sorted(allf - in_snap)
inprog = [m for m in missing if '_inprogress_' in m]
print('missing:', len(missing), '| inprogress:', len(inprog))
for m in missing:
    if '_inprogress_' not in m:
        print('NOT inprogress:', m)
