"""Essential quality checks for normalized values.

These checks are additive to the Silver v2 validation that already runs in
``core.normalize()``. They never discard data: a rejected value keeps its raw
evidence and is reported, not deleted.

Checks performed
----------------
1. The canonical key exists in the dictionary.
2. The value has the declared data type.
3. The unit matches the attribute's canonical unit.
4. The value is within a sane range for the attribute.
5. The raw value was retained.
6. The attribute is applicable to the record's subcategory.
7. Duplicate attribute values are detected.
8. Conflicting values for one attribute are detected.
9. An empty string is not silently treated as a value.
10. Ranges and compound values are not forced into a scalar.
"""
from __future__ import annotations

from decimal import Decimal
from typing import Any, Optional

PASS = 'PASS'
WARNING = 'WARNING'
REJECT = 'REJECT'
UNRESOLVED = 'UNRESOLVED'

# Sane ranges per attribute. These are wide enough not to reject legitimate
# hardware and narrow enough to catch unit-parsing accidents.
_RANGES = {
    'memory.installed_capacity_gb': (Decimal('0.001'), Decimal('4096')),
    'memory.capacity_per_module_gb': (Decimal('0.001'), Decimal('512')),
    'memory.supported_maximum': (Decimal('0.001'), Decimal('4096')),
    'memory.module_count': (Decimal('1'), Decimal('64')),
    'memory.slot_count': (Decimal('1'), Decimal('64')),
    'memory.frequency_mhz': (Decimal('100'), Decimal('20000')),
    'storage.capacity_gb': (Decimal('0.001'), Decimal('262144')),
    'network.port_count': (Decimal('1'), Decimal('256')),
    'display.size_inches': (Decimal('1'), Decimal('120')),
    'display.refresh_rate_hz': (Decimal('1'), Decimal('2000')),
    'display.response_time': (Decimal('0.01'), Decimal('1000')),
    'display.brightness': (Decimal('1'), Decimal('20000')),
    'display.resolution_width_px': (Decimal('1'), Decimal('20000')),
    'display.resolution_height_px': (Decimal('1'), Decimal('20000')),
    'mouse.sensor_dpi': (Decimal('1'), Decimal('1000000')),
    'power.psu_rating': (Decimal('1'), Decimal('5000')),
    'physical.weight': (Decimal('0.001'), Decimal('1000')),
    'cpu.cores': (Decimal('1'), Decimal('256')),
    'cpu.threads': (Decimal('1'), Decimal('1024')),
}

# A value that could not be reduced to a single scalar.
COMPOUND_INDICATORS = (' to ', '-', '/', '(', ')', ' x ', '×')


def validate_value(*, attribute_id: str, value: Any, unit: Optional[str],
                   dictionary, subcategory: Optional[str],
                   raw_value: Any, is_range: bool = False,
                   is_compound: bool = False) -> tuple:
    """Validate one normalized value.

    Returns ``(status, issues)`` where status is one of PASS / WARNING /
    REJECT / UNRESOLVED.
    """
    issues = []

    if not dictionary.has(attribute_id):
        return REJECT, ['attribute:unknown_canonical_key']

    if subcategory is None:
        # The subtype is unresolved. A universal attribute (brand, model,
        # weight, ...) does not depend on the product type and may still be
        # populated; a type-specific one may not.
        if not getattr(dictionary, 'is_universal', lambda _a: False)(attribute_id):
            return UNRESOLVED, ['attribute:subtype_scope_excluded']
    elif not dictionary.applies_to(attribute_id, subcategory):
        return UNRESOLVED, ['attribute:subtype_scope_excluded']

    declared_type = dictionary.data_type(attribute_id)
    if declared_type in ('integer', 'decimal'):
        if not (type(value) is int or isinstance(value, Decimal)):
            return REJECT, ['attribute:type_mismatch']
    elif declared_type == 'string':
        if not isinstance(value, str):
            return REJECT, ['attribute:type_mismatch']
        if not value.strip():
            return REJECT, ['attribute:empty_string']

    canonical_unit = dictionary.canonical_unit(attribute_id)
    if canonical_unit is not None and unit is not None and unit != canonical_unit:
        issues.append('attribute:canonical_unit_mismatch')
        return WARNING, issues

    if isinstance(value, Decimal) and not value.is_finite():
        return REJECT, ['attribute:nonfinite']

    bounds = _RANGES.get(attribute_id)
    if bounds is not None and isinstance(value, (int, Decimal)):
        low, high = bounds
        if not (low <= Decimal(value) <= high):
            return REJECT, ['attribute:out_of_range']

    if raw_value is None:
        return REJECT, ['raw:missing']

    if is_range:
        issues.append('value:range_preserved')
    elif is_compound:
        issues.append('value:compound_preserved')

    return (WARNING if issues else PASS), issues


def _normalized_key(value: dict):
    """Comparable identity of one atomic value.

    The normalized value is the identity of the claim. The raw string is only
    the identity when no normalized value exists. This matters because one
    source often states the same fact in several keys at different levels of
    detail ('256GB', 'SSD 256GB M2 PCIe', 'Ổ cứng SSD ... 256GB'); those are
    one fact, not a conflict.
    """
    if not isinstance(value, dict):
        return ('raw', repr(value))
    number = value.get('number_value')
    if number is not None:
        return ('number', str(number))
    text = value.get('text_value')
    if text is not None:
        return ('text', str(text).strip().casefold())
    boolean = value.get('boolean_value')
    if boolean is not None:
        return ('boolean', str(boolean))
    return ('raw', str(value.get('raw_value')))


def detect_conflicts(attributes: dict) -> list:
    """Report attributes whose claims disagree after normalization.

    Two claims that normalize to the same value are corroboration, not a
    conflict. A conflict is a genuine disagreement, for example two different
    CPU part numbers for the same machine.
    """
    conflicts = []
    for attribute_id, values in attributes.items():
        if not isinstance(values, list) or len(values) < 2:
            continue
        keys = {_normalized_key(v) for v in values}
        if len(keys) > 1:
            conflicts.append({
                'attribute_id': attribute_id,
                'code': 'ATTRIBUTE_CONFLICT_DISTINCT_VALUES',
                'claim_count': len(values),
                'distinct_values': sorted(str(k[1]) for k in keys),
                'raw_paths': sorted({v.get('raw_path') for v in values
                                     if isinstance(v, dict)}),
            })
    return conflicts


def detect_duplicates(attributes: dict) -> list:
    """Report the same attribute emitted twice from the same raw path."""
    duplicates = []
    for attribute_id, values in attributes.items():
        if not isinstance(values, list) or len(values) < 2:
            continue
        seen = {}
        for value in values:
            if not isinstance(value, dict):
                continue
            key = (value.get('raw_path'), value.get('raw_value'))
            seen[key] = seen.get(key, 0) + 1
        for (path, raw), count in seen.items():
            if count > 1:
                duplicates.append({
                    'attribute_id': attribute_id,
                    'code': 'ATTRIBUTE_DUPLICATE',
                    'raw_path': path,
                    'count': count,
                })
    return duplicates


def looks_compound(raw: Any) -> bool:
    """True when a raw string carries more than one claim."""
    if not isinstance(raw, str):
        return False
    text = raw.strip()
    if not text:
        return False
    return any(indicator in text for indicator in COMPOUND_INDICATORS)
