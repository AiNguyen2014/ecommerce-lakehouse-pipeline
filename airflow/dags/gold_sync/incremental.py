"""Read-only diff and incremental planning for Gold serving targets.

This module contains pure operations only. It never opens a database connection;
callers supply target rows and Gold-derived rows, then choose whether to apply a
separately reviewed plan.
"""
from __future__ import annotations
import hashlib
import json
from collections.abc import Iterable


def canonical(value):
    if isinstance(value, dict):
        return {k: canonical(value[k]) for k in sorted(value)}
    if isinstance(value, (list, tuple)):
        return [canonical(v) for v in value]
    return value


def row_hash(row, fields):
    payload = {field: canonical(row.get(field)) for field in fields}
    return hashlib.sha256(json.dumps(payload, ensure_ascii=False, sort_keys=True,
                                     separators=(',', ':'), default=str).encode()).hexdigest()


def diff_rows(source: Iterable[dict], target: Iterable[dict], key_fields, value_fields):
    """Return deterministic added/changed/unchanged/missing key sets."""
    src = {tuple(row.get(k) for k in key_fields): row for row in source}
    dst = {tuple(row.get(k) for k in key_fields): row for row in target}
    added = sorted(set(src) - set(dst), key=str)
    missing = sorted(set(dst) - set(src), key=str)
    changed = sorted(
        (k for k in set(src) & set(dst)
         if row_hash(src[k], value_fields) != row_hash(dst[k], value_fields)),
        key=str)
    unchanged = sorted(set(src) & set(dst) - set(changed), key=str)
    return {'source_count': len(src), 'target_count': len(dst),
            'added': added, 'changed': changed, 'unchanged': unchanged,
            'missing': missing, 'add_count': len(added), 'change_count': len(changed),
            'unchanged_count': len(unchanged), 'missing_count': len(missing)}


def incremental_plan(diff, allow_deletes=False):
    """Translate a diff into an explicit operation plan; deletes are opt-in."""
    return {'upsert_keys': diff['added'] + diff['changed'],
            'delete_keys': diff['missing'] if allow_deletes else [],
            'blocked_delete_keys': [] if allow_deletes else diff['missing'],
            'requires_review': bool(diff['missing'] and not allow_deletes)}
