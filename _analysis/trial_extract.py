"""Trial run (local, no Spark): apply role_map.json to all processed records.

For every spec key mapped to a dictionary attribute, attempt to parse the raw value
into a typed claim following the frozen pipeline's conservative policy:
- decimal attribute: extract the first number; flag UNVERIFIED_UNIT when the expected
  canonical unit token is not printed in the value; count-type units are OK bare.
- string attribute: OK when the trimmed value is non-empty and short (<=400 chars).
No unit conversion is performed; no value is invented. Output: summary table,
suspicious mappings (low parse success), and a sample CSV for eyeballing.
"""
import csv
import json
import re
from collections import Counter, defaultdict
from pathlib import Path

ROOT = Path('D:/lakehouse-pipelines/data/processed')
CFG = Path(r'D:/lakehouse-pipelines/.worktrees/silver-semantic-vnext/silver-pilot/silver/v2/config/silver_release_candidate.json')
OUT = Path('D:/lakehouse-pipelines/_analysis')

cfg = json.load(open(CFG, encoding='utf-8'))
ATTR = {a['attribute_id']: a for a in cfg['dictionary']['attributes']}
RM = json.load(open(OUT / 'role_map.json', encoding='utf-8'))
MMAPS = RM['maps']


def resolve(src, cat, key):
    """category override > wildcard default > None (skip)."""
    m = MMAPS.get(src, {})
    v = m.get(cat, {}).get(key)
    if v is None:
        v = m.get('*', {}).get(key)
    return v


MAPPED = {s: {k: t for k, t in m['*'].items() if not t.startswith('UNMAPPED')}
          for s, m in MMAPS.items()}

# canonical_unit -> regex token that must be printed in the value to call it verified
UNIT_TOKEN = {
    'W': r'(?i)\bW\b', 'Wh': r'(?i)\bWH\b', 'count': None,
    'GHz': r'(?i)\bGHz\b', 'MHz': r'(?i)\bMHz\b', 'Hz': r'(?i)\bHz\b',
    'GB': r'(?i)\bGB\b', 'MB': r'(?i)\bMB\b', 'MB/s': r'(?i)MB\s*/\s*s',
    'inch': r'(?i)inch|"\b', 'ms': r'(?i)\bms\b',
    'cd/m2': r'(?i)nits?|cd\s*/\s*m', 'pixel': r'\d+\s*[xX×]\s*\d+',
    'kg': r'(?i)\b(kg|g)\b',
}
NUM = re.compile(r'\d+(?:[.,]\d+)*')


def parse_number(text):
    m = NUM.search(text)
    if not m:
        return None
    raw = m.group(0)
    # 2,29 Kg -> 2.29 ; 1.200 -> 1200 ; 12.000.000 -> 12000000
    if re.fullmatch(r'\d{1,3}(?:[.,]\d{3})+', raw):
        return raw.replace(',', '').replace('.', '')
    if re.fullmatch(r'\d+[.,]\d{1,2}', raw):
        return raw.replace(',', '.')
    return raw


def attempt(src, key, attr_id, value):
    a = ATTR[attr_id]
    if a['data_type'] == 'string':
        s = str(value).strip()
        if not s or s in ('', '-', 'N/A', 'n/a', 'Không', 'không', 'No', 'NO', 'None', 'null'):
            return 'EMPTY', None
        if len(s) > 400:
            return 'LONG_TEXT', None
        return 'OK', s
    text = str(value)
    n = parse_number(text)
    if n is None:
        return 'NO_NUMBER', None
    unit = UNIT_TOKEN.get(a.get('canonical_unit'), None)
    composite = len(NUM.findall(text)) > 1
    if a.get('canonical_unit') == 'count':
        return ('OK' if not composite else 'COMPOSITE'), int(n)
    if unit and re.search(unit, text):
        return ('OK' if not composite else 'COMPOSITE'), n
    return 'UNVERIFIED_UNIT' + ('+COMPOSITE' if composite else ''), n


by_key = defaultdict(Counter)          # (src, key, attr) -> status counts
by_attr = defaultdict(Counter)         # (src, attr) -> OK-family counts
total_records = Counter()
samples = defaultdict(list)

for p in sorted(ROOT.glob('*/*/*/products_*.json')):
    src = p.parts[4]
    cat = p.name[len('products_'):-5]
    m = MAPPED.get(src, {})
    mcat = MMAPS.get(src, {}).get(cat, {})
    keys_all = set(m) | set(mcat)
    if not keys_all:
        continue
    for line in open(p, encoding='utf-8'):
        line = line.strip()
        if not line:
            continue
        rec = json.loads(line)
        total_records[src] += 1
        spec = rec.get('specifications')
        if not isinstance(spec, dict):
            continue
        for key in keys_all:
            attr_id = resolve(src, cat, key)
            if attr_id is None or attr_id.startswith('UNMAPPED'):
                continue
            if key not in spec:
                continue
            status, val = attempt(src, key, attr_id, spec[key])
            k = (src, key, attr_id)
            by_key[k][status] += 1
            if status in ('OK', 'COMPOSITE'):
                by_attr[(src, attr_id)][status] += 1
                if len(samples[src]) < 60 and status == 'OK':
                    samples[src].append({
                        'source': src, 'category': cat,
                        'product': rec.get('product_name', '')[:80],
                        'spec_key': key, 'attribute': attr_id,
                        'raw_value': str(spec[key])[:120], 'parsed': str(val),
                        'status': status,
                    })

print(f"{'source':<15} {'records':>9}")
for s in sorted(total_records):
    print(f'{s:<15} {total_records[s]:>9}')
print()

print('=== claims by source x attribute (OK+COMPOSITE) ===')
tot = Counter()
for (src, aid), c in sorted(by_attr.items()):
    n = c.get('OK', 0) + c.get('COMPOSITE', 0)
    print(f'{src:<15} {aid:<32} {n:>7d} ok {c.get("COMPOSITE",0):>5d} composite')
    tot[src] += n
print('\ntotal OK-family claims by source:', dict(tot))

print()
print('=== suspicious mappings: mapped keys where <25% of non-empty values parse (top 20 by volume) ===')
rows = []
for (src, key, aid), c in by_key.items():
    den = c.get('OK', 0) + c.get('COMPOSITE', 0) + c.get('UNVERIFIED_UNIT', 0) + c.get('UNVERIFIED_UNIT+COMPOSITE', 0) + c.get('NO_NUMBER', 0) + c.get('LONG_TEXT', 0)
    ok = c.get('OK', 0) + c.get('COMPOSITE', 0)
    if den:
        rows.append((ok / den, den, src, key, aid, dict(c)))
rows.sort(key=lambda r: (-r[1], r[0]))
for ratio, den, src, key, aid, c in rows:
    if ratio >= 0.25:
        break
    print(f'{ratio:6.1%}  n={den:<6d} {src:<13} {key!r} -> {aid}  {c}')

summary = {
    'records': dict(total_records),
    'claims_by_source_attribute': {f'{s}|{a}': dict(c) for (s, a), c in by_attr.items()},
    'all_status_counts': {f'{s}|{k}|{a}': dict(c) for (s, k, a), c in sorted(by_key.items())},
}
(OUT / 'trial_summary.json').write_text(json.dumps(summary, ensure_ascii=False, indent=1), encoding='utf-8')
print(f'\nwrote {OUT}/trial_summary.json')

try:
    with open(OUT / 'trial_samples.csv', 'w', encoding='utf-8-sig', newline='') as f:
        w = csv.DictWriter(f, fieldnames=['source', 'category', 'product', 'spec_key', 'attribute', 'raw_value', 'parsed', 'status'])
        w.writeheader()
        for src in sorted(samples):
            for s in samples[src]:
                w.writerow(s)
    print(f'wrote {OUT}/trial_samples.csv')
except PermissionError:
    print(f'!! could not write trial_samples.csv (file locked? close it in the IDE)')
