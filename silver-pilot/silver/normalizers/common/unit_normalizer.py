"""Exact unit normalization for the MVP attribute set.

Only conversions needed by P0/P1 attributes are implemented. Every conversion
is exact; nothing is rounded or approximated. The printed token is always kept
as ``original_unit``.

Units of different dimensions are never equated: ``MHz`` (clock) and
``MT/s`` (transfer rate) stay distinct, matching the existing Silver v2
semantics.
"""
from __future__ import annotations

import re
from decimal import Decimal
from typing import Optional, Tuple

# dimension -> {printed token: (canonical unit, factor)}
_DIMENSIONS = {
    'capacity': {
        'gb': ('GB', Decimal('1')),
        'gb(s)': ('GB', Decimal('1')),
        'tb': ('GB', Decimal('1000')),
        'mb': ('GB', Decimal('0.001')),
    },
    'clock': {
        'mhz': ('MHz', Decimal('1')),
        'ghz': ('GHz', Decimal('1')),
    },
    'refresh': {
        'hz': ('Hz', Decimal('1')),
    },
    'time': {
        'ms': ('ms', Decimal('1')),
    },
    'length': {
        'inch': ('inch', Decimal('1')),
        'inches': ('inch', Decimal('1')),
        '"': ('inch', Decimal('1')),
    },
    'luminance': {
        'nits': ('cd/m2', Decimal('1')),
        'nit': ('cd/m2', Decimal('1')),
        'cd/m2': ('cd/m2', Decimal('1')),
        'cd/m²': ('cd/m2', Decimal('1')),
    },
    'power': {
        'w': ('W', Decimal('1')),
        'kw': ('W', Decimal('1000')),
    },
    'mass': {
        'kg': ('kg', Decimal('1')),
        'g': ('kg', Decimal('0.001')),
    },
    'count': {
        'count': ('count', Decimal('1')),
        'cổng': ('count', Decimal('1')),
        'ports': ('count', Decimal('1')),
        'port': ('count', Decimal('1')),
        'khe': ('count', Decimal('1')),
        'slots': ('count', Decimal('1')),
        'slot': ('count', Decimal('1')),
    },
    'dpi': {
        'dpi': ('dpi', Decimal('1')),
    },
    'pixel': {
        'pixel': ('pixel', Decimal('1')),
        'pixels': ('pixel', Decimal('1')),
        'px': ('pixel', Decimal('1')),
    },
}

# Canonical unit -> dimension, used to reject cross-dimension conversions.
_CANONICAL_DIMENSION = {}
for _dim, _members in _DIMENSIONS.items():
    for _token, (_canonical, _factor) in _members.items():
        _CANONICAL_DIMENSION.setdefault(_canonical, _dim)


def _key(token: str) -> str:
    return str(token or '').strip().casefold().replace('²', '2')


def normalize(value, printed_unit: str, canonical_unit: Optional[str] = None):
    """Return ``(Decimal, canonical_unit, original_unit)`` or ``None``.

    ``None`` is returned when the unit is unknown, when the printed unit is
    incompatible with the requested canonical unit, or when the value is not
    a number. The caller then keeps the raw value.
    """
    if value is None:
        return None
    try:
        amount = Decimal(str(value))
    except Exception:
        return None
    if not amount.is_finite():
        return None

    key = _key(printed_unit)
    match = None
    for members in _DIMENSIONS.values():
        if key in members:
            match = members[key]
            break
    if match is None:
        return None
    unit, factor = match

    if canonical_unit is not None:
        if unit != canonical_unit:
            # Only allow the conversion when both units share a dimension and
            # the canonical unit is one this module can express.
            if _CANONICAL_DIMENSION.get(unit) != _CANONICAL_DIMENSION.get(canonical_unit):
                return None
            target = None
            for members in _DIMENSIONS.values():
                for token, (canonical, _f) in members.items():
                    if canonical == canonical_unit and token == key:
                        target = (canonical, _f)
                        break
                if target:
                    break
            if target is None:
                return None
            unit, factor = target

    converted = amount * factor
    if converted != converted.quantize(converted):
        return None
    return converted, unit, str(printed_unit).strip()


def extract(raw, unit_pattern: str, canonical_unit: Optional[str] = None):
    """Parse ``'<number> <unit>'`` and normalize it.

    Returns ``(Decimal, canonical_unit, original_unit)`` or ``None``.
    """
    if not isinstance(raw, str):
        return None
    match = re.fullmatch(
        r'\s*(?P<num>\d+(?:[.,]\d+)?)\s*(?P<unit>' + unit_pattern + r')\s*', raw, re.I)
    if not match:
        return None
    number_text = match.group('num').replace(',', '.')
    return normalize(number_text, match.group('unit'), canonical_unit)
