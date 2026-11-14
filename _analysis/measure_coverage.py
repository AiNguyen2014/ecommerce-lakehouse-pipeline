"""Measure spec-key normalization coverage across all 6 sources against role_map.json.

For each source, count:
  - distinct top-level spec keys observed
  - leaf-value occurrences (sum of key frequencies)
  - which observed keys are MAPPED (target a valid dictionary attribute) vs UNMAPPED
  - which observed keys are ABSENT from the map (missed keys)
Output: per-source coverage table + a top list of unmapped keys to consider next.
"""
import json
from collections import Counter, defaultdict
from pathlib import Path

CFG = Path(r'D:/lakehouse-pipelines/.worktrees/silver-semantic-vnext/silver-pilot/silver/v2/config/silver_release_candidate.json')
root = Path('D:/lakehouse-pipelines/data/processed')
rm = json.load(open(Path('D:/lakehouse-pipelines/_analysis/role_map.json'), encoding='utf-8'))

dict_ids = {a['attribute_id'] for a in json.load(open(CFG, encoding='utf-8'))['dictionary']['attributes']}

# validate map targets (3-level: maps[src][cat or '*'][key] -> target)
bad_targets = {}
for src, cats in rm['maps'].items():
    for cat, m in cats.items():
        for k, tgt in m.items():
            if not tgt.startswith('UNMAPPED') and tgt not in dict_ids:
                bad_targets.setdefault(src, []).append((cat, k, tgt))
if bad_targets:
    print('!! map targets not in dictionary:', json.dumps(bad_targets, ensure_ascii=False, indent=1))
else:
    print('All non-UNMAPPED map targets exist in the dictionary. OK')

# per source: keys with ANY non-UNMAPPED target somewhere = mapped;
# keys whose only entries are UNMAPPED = explicitly-unmapped; else = missed
mapped = {}
mapped_un = {}
for src, cats in rm['maps'].items():
    entries = defaultdict(list)
    for cat, m in cats.items():
        for k, tgt in m.items():
            entries[k].append(tgt)
    for k, tgts in entries.items():
        if any(not t.startswith('UNMAPPED') for t in tgts):
            mapped[src] = dict(mapped.get(src, {}), **{k: 1})
        else:
            mapped_un[src] = dict(mapped_un.get(src, {}), **{k: 1})
mapped = {src: set(v) for src, v in mapped.items()}
mapped_un = {src: set(v) for src, v in mapped_un.items()}

# observe keys per source across ALL files (top-level, literal keys)
obs = defaultdict(Counter)
for p in sorted(root.glob('*/*/*/products_*.json')):
    src = p.parts[4]
    for line in open(p, encoding='utf-8'):
        line = line.strip()
        if not line:
            continue
        spec = json.loads(line).get('specifications')
        if isinstance(spec, dict):
            for k in spec:
                obs[src][k] += 1

out = []
for src in sorted(obs):
    tot = sum(obs[src].values())
    keys_total = len(obs[src])
    keys_mapped = 0
    val_mapped = 0
    keys_miss = 0
    val_miss = 0
    miss = Counter()
    for k, c in obs[src].items():
        if k in mapped.get(src, {}):
            keys_mapped += 1
            val_mapped += c
        elif k in mapped_un.get(src, {}):
            keys_mapped += 1  # explicitly UNMAPPED: accounted for, not a miss
        else:
            keys_miss += 1
            val_miss += c
            miss[k] = c
    out.append((src, keys_total, keys_mapped, keys_miss, tot, val_mapped, val_miss, miss))

print(f'\n{"source":<15} {"keys":>5} {"mapped":>6} {"missed":>6} | {"leafvals":>9} {"mappedval%":>9} {"missedval%":>9}')
for src, kt, km, kmi, tot, vm, vmi, _ in out:
    print(f'{src:<15} {kt:>5} {km:>6} {kmi:>6} | {tot:>9} {100*vm/tot:>8.1f}% {100*vmi/tot:>8.1f}%')

print('\n=== Top 15 most-frequent MISSED keys per source (candidates to add next) ===')
for src, *_ , miss in out:
    print(f'\n{src}:')
    for k, c in miss.most_common(15):
        print(f'   {c:>8d}  {k!r}')

# write full report
report = {
    'dictionary_attribute_count': len(dict_ids),
    'per_source': {
        src: {
            'distinct_spec_keys': kt,
            'keys_in_map': km,
            'keys_missed': kmi,
            'total_leaf_values': tot,
            'mapped_leaf_values_pct': round(100 * vm / tot, 2),
            'missed_leaf_values_pct': round(100 * vmi / tot, 2),
            'top_missed': miss.most_common(20),
        }
        for src, kt, km, kmi, tot, vm, vmi, miss in out
    }
}
Path('D:/lakehouse-pipelines/_analysis/coverage_report.json').write_text(
    json.dumps(report, ensure_ascii=False, indent=2), encoding='utf-8')
print('\n-> wrote _analysis/coverage_report.json')
