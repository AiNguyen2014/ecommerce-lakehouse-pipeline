"""Show what the normalized output actually looks like.

Normalizes a few real Bronze records and prints the full engine output
(atomic values, provenance, quality) so a reviewer can inspect one record
without running Spark.

Usage::

    python silver-pilot/silver/audit/sample_output.py <source> <category> [count]

Example::

    python silver-pilot/silver/audit/sample_output.py hoanghamobile computer_monitors 2
"""
from __future__ import annotations

import json
import sys
from decimal import Decimal
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from normalizers.common.normalization_engine import normalize_record, register  # noqa: E402
from coverage_report import _register_all, _latest  # noqa: E402


def _default(value):
    if isinstance(value, Decimal):
        return str(value)
    return str(value)


def main() -> int:
    if len(sys.argv) < 3:
        print('usage: sample_output.py <source> <category> [count]')
        return 2
    source, category = sys.argv[1], sys.argv[2]
    count = int(sys.argv[3]) if len(sys.argv) > 3 else 2

    _register_all()
    path = _latest(source, category)
    if path is None:
        print('no Bronze file for %s/%s' % (source, category))
        return 1

    shown = 0
    with open(path, encoding='utf-8') as handle:
        for line in handle:
            if shown >= count:
                break
            record = json.loads(line)
            result = normalize_record(record)
            payload = result.as_dict()

            print('=== %s record %s' % (record.get('product_name') or '?',
                                        payload['observation_id'][:12]))
            print('  subtype: %s (%s)' % (result.subtype.get('subcategory'),
                                           result.subtype.get('tier')))
            print('  quality: %s' % json.dumps(payload['quality']))
            if result.attributes:
                # Show up to 3 attributes, with all their values.
                for attribute_id in sorted(result.attributes)[:3]:
                    values = result.attributes[attribute_id]
                    print('  %s: %d value(s)' % (attribute_id, len(values)))
                    for value in values[:2]:
                        print('    %s' % json.dumps(value, default=_default))
                omitted = len(result.attributes) - 3
                if omitted > 0:
                    print('  ... +%d more attributes' % omitted)
            if result.unresolved:
                reasons = {}
                for entry in result.unresolved:
                    reasons[entry['reason']] = reasons.get(entry['reason'], 0) + 1
                print('  unresolved: %s' % json.dumps(
                    {k: v for k, v in sorted(reasons.items())},
                    ensure_ascii=False))
            if result.rejected:
                print('  rejected: %s' % json.dumps(result.rejected, default=_default))
            print()
            shown += 1
    return 0


if __name__ == '__main__':
    raise SystemExit(main(sys.argv))
