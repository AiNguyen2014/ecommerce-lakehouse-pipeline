"""Verify role_map.json targets exist in the v2 dictionary; report gaps/typos."""
import json
from pathlib import Path

cfg = json.load(open(
    Path(r'D:/lakehouse-pipelines/.worktrees/silver-semantic-vnext/silver-pilot/silver/v2/config/silver_release_candidate.json'),
    encoding='utf-8'))
dict_ids = {a['attribute_id'] for a in cfg['dictionary']['attributes']}
print('dictionary attribute count:', len(dict_ids))
print('\nFull dictionary attribute_id list:')
for a in sorted(dict_ids):
    print(' ', a)

rm = json.load(open(Path(r'D:/lakehouse-pipelines/_analysis/role_map.json'), encoding='utf-8'))
targets = set()
for src, m in rm['maps'].items():
    for key, tgt in m.items():
        if not tgt.startswith('UNMAPPED'):
            targets.add(tgt)
print('\nrole_map targets:', sorted(targets))
print('\nTargets NOT in dictionary (need fix or drop):')
for t in sorted(targets - dict_ids):
    print('  MISSING:', t)
print('\nTargets that ARE in dictionary:')
for t in sorted(targets & dict_ids):
    print('  ok:', t)
