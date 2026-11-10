"""Coverage and quality audit for the Silver MVP.

Read-only: it normalizes the Bronze ``data/processed`` records and writes a
report next to the code. It never touches Bronze, Iceberg or the published
Silver tables.

Run with::

    python silver-pilot/silver/audit/coverage_report.py

The report is split per source/category into:

- records seen, records that produced at least one normalized attribute;
- per-attribute counts (normalized values emitted);
- unresolved/rejected value counts and their top reasons;
- conflicts and duplicates detected by the quality validator;
- subtype resolution outcome.

The numbers are the MVP "did it work" signal: they show real coverage without
inventing a target.
"""
from __future__ import annotations

import collections
import json
import sys
from decimal import Decimal
from pathlib import Path

SILVER_ROOT = Path(__file__).resolve().parents[1]
REPO_ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(SILVER_ROOT))

from normalizers.common.normalization_engine import normalize_record, register  # noqa: E402

# The source/category pairs that have a real mapping (MVP scope).
_MVP_CASES = [
    ('hoanghamobile', 'computer_monitors'),
    ('thuancomputer', 'motherboards'),
    ('phucanh', 'networking_devices'),
    ('cellphones', 'desktop_computers'),
    ('phongvu', 'pc_components'),
    ('fptshop', 'gaming_devices'),
]


def _register_all() -> None:
    from normalizers.hoanghamobile import mapping as hh
    from normalizers.thuancomputer import mapping as tc
    from normalizers.phucanh import mapping as pa
    from normalizers.cellphones import mapping as cp
    from normalizers.phongvu import mapping as pv
    from normalizers.fptshop import mapping as fs
    register('hoanghamobile', hh.register_source())
    register('thuancomputer', tc.register_source())
    register('phucanh', pa.register_source())
    register('cellphones', cp.register_source())
    register('phongvu', pv.register_source())
    register('fptshop', fs.register_source())


def _latest(source: str, category: str) -> Path | None:
    import glob
    files = sorted(glob.glob(str(REPO_ROOT / 'data' / 'processed' / source /
                                 'ingest_date=*' / 'batch=*' /
                                 ('products_%s.json' % category))))
    return Path(files[-1]) if files else None


def _audit_case(source: str, category: str) -> dict:
    path = _latest(source, category)
    stats = {
        'source': source, 'category': category, 'input_file': str(path),
        'records': 0, 'records_with_attributes': 0,
        'attribute_values': collections.Counter(),
        'unresolved_reasons': collections.Counter(),
        'rejected_reasons': collections.Counter(),
        'conflicts': 0, 'duplicates': 0,
        'subtype_outcomes': collections.Counter(),
        'quality_statuses': collections.Counter(),
    }
    if path is None:
        stats['error'] = 'input_file_not_found'
        return stats

    with open(path, encoding='utf-8') as handle:
        for line in handle:
            line = line.strip()
            if not line:
                continue
            record = json.loads(line)
            stats['records'] += 1
            result = normalize_record(record)
            payload = result.as_dict()
            if result.attributes:
                stats['records_with_attributes'] += 1
            for attribute_id, values in result.attributes.items():
                stats['attribute_values'][attribute_id] += len(values)
            for entry in result.unresolved:
                stats['unresolved_reasons'][entry['reason']] += 1
            for entry in result.rejected:
                stats['rejected_reasons'][entry['reason']] += 1
            stats['conflicts'] += len(payload['quality']['conflicts'])
            stats['duplicates'] += len(payload['quality']['duplicates'])
            stats['subtype_outcomes'][str(result.subtype.get('subcategory'))] += 1
            stats['quality_statuses'][payload['quality']['status']] += 1
    return stats


def _plain(counter: collections.Counter) -> dict:
    return {k: int(v) for k, v in sorted(counter.items(),
                                         key=lambda kv: (-kv[1], str(kv[0])))}


def build_report() -> dict:
    _register_all()
    cases = []
    for source, category in _MVP_CASES:
        stats = _audit_case(source, category)
        stats['attribute_values'] = _plain(stats['attribute_values'])
        stats['unresolved_reasons'] = _plain(stats['unresolved_reasons'])
        stats['rejected_reasons'] = _plain(stats['rejected_reasons'])
        stats['subtype_outcomes'] = _plain(stats['subtype_outcomes'])
        stats['quality_statuses'] = _plain(stats['quality_statuses'])
        cases.append(stats)
    return {
        'title': 'Silver MVP coverage and quality audit',
        'cases': cases,
        'note': ('Read-only audit over data/processed Bronze files; it does '
                 'not write to Iceberg or published Silver.'),
    }


def _json_default(value):
    if isinstance(value, Decimal):
        return str(value)
    return str(value)


def main() -> int:
    report = build_report()
    out = SILVER_ROOT / 'audit' / 'coverage_report.json'
    out.write_text(json.dumps(report, ensure_ascii=False, indent=2,
                              default=_json_default), encoding='utf-8')

    print('Silver MVP coverage audit')
    print('written to', out)
    for case in report['cases']:
        if case.get('error'):
            print('  %s/%s: %s' % (case['source'], case['category'], case['error']))
            continue
        total = case['records'] or 1
        hit = case['records_with_attributes']
        print('  %s/%s: %d records, %d with attributes (%.1f%%)'
              % (case['source'], case['category'], case['records'], hit,
                 100.0 * hit / total))
        for attribute_id, count in list(case['attribute_values'].items())[:10]:
            print('      %-28s %5d' % (attribute_id, count))
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
