import json
from collections import Counter
from pathlib import Path

c = json.load(open(Path(r'D:/lakehouse-pipelines/.worktrees/silver-semantic-vnext/silver-pilot/silver/v2/config/silver_release_candidate.json'), encoding='utf-8'))
pat = Counter()
for s in c['snapshot']:
    mp = s.get('manifest_path', '')
    pat[mp.split('\\units\\')[-2] if '\\units\\' in mp else mp.split('units/')[0]] += 1
for k, v in pat.most_common():
    print(v, '...', k)
s0 = c['snapshot'][0]
keep = {k: v for k, v in s0.items() if k != 'control_checks'}
print(json.dumps(keep, ensure_ascii=False, indent=1)[:2500])
print('control_checks:', json.dumps(s0.get('control_checks'), indent=1))
