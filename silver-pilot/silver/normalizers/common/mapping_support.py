"""Helpers shared by the source-specific mapping modules.

This module contains no source alias and no category rule: it only carries
the repetitive plumbing (look up a raw value, validate it, attach provenance)
so that each website module stays a thin list of rules.
"""
from __future__ import annotations

from decimal import Decimal
from typing import Any, Optional

from . import provenance
from .quality_validator import validate_value


def raw_value_at(specifications, key: str):
    """Return the raw value for a specification key, or ``None``.

    The key must match exactly: this framework does not fuzzy-match source
    labels. A missing key is NULL, not an error.
    """
    if not isinstance(specifications, dict):
        return None
    if key not in specifications:
        return None
    return specifications[key]


def emit(result, dictionary, *, attribute_id: str, value: Any, unit: Optional[str],
         raw_value: Any, raw_path: str, mapping_id: str,
         subcategory: Optional[str], method: str = provenance.METHOD_DIRECT,
         basis: str = provenance.BASIS_EXPLICIT_FIELD,
         qualifier: Optional[str] = None,
         original_unit: Optional[str] = None,
         is_range: bool = False, is_compound: bool = False) -> bool:
    """Validate one value and attach it to the result.

    Returns True when the value was accepted (PASS or WARNING), False when it
    was rejected or left unresolved. The raw value is always retained by the
    caller through ``specifications.unmapped``.
    """
    if value is None:
        result.add_unresolved(raw_path=raw_path, raw_value=raw_value,
                              reason='value:not_parsed')
        return False

    status, issues = validate_value(
        attribute_id=attribute_id, value=value, unit=unit,
        dictionary=dictionary, subcategory=subcategory,
        raw_value=raw_value, is_range=is_range, is_compound=is_compound)

    if status == 'REJECT':
        result.add_rejected(raw_path=raw_path, raw_value=raw_value,
                            reason=issues[0] if issues else 'validation:rejected')
        return False
    if status == 'UNRESOLVED':
        result.add_unresolved(raw_path=raw_path, raw_value=raw_value,
                              reason=issues[0] if issues else 'validation:unresolved')
        return False

    atomic = provenance.atomic_value(
        attribute_id=attribute_id, value=value, unit=unit,
        raw_value=raw_value, raw_path=raw_path, mapping_id=mapping_id,
        observation_id=result.observation_id, source=result.source,
        source_category=result.source_category,
        normalization_method=method, validation=status,
        basis=basis, qualifier=qualifier, original_unit=original_unit)
    result.add_attribute(attribute_id, atomic)
    for issue in issues:
        if issue not in result.issues:
            result.issues.append(issue)
    return True


def emit_text(result, dictionary, *, attribute_id: str, raw_value: Any,
              raw_path: str, mapping_id: str, subcategory: Optional[str],
              method: str = provenance.METHOD_DIRECT,
              basis: str = provenance.BASIS_EXPLICIT_FIELD,
              max_length: int = 200) -> bool:
    """Emit a trimmed single-block text value (used for verbatim attributes)."""
    from .value_parser import verbatim_text
    text = verbatim_text(raw_value, max_len=max_length)
    if text is None:
        result.add_unresolved(raw_path=raw_path, raw_value=raw_value,
                              reason='value:not_verbatim_text')
        return False
    return emit(result, dictionary, attribute_id=attribute_id, value=text,
                unit=None, raw_value=raw_value, raw_path=raw_path,
                mapping_id=mapping_id, subcategory=subcategory,
                method=method, basis=basis)


def is_blank(value) -> bool:
    """NULL / empty / placeholder detection.

    An empty string, a dash or an explicit "n/a" are treated as absent. They
    are never converted to a value and never converted to zero.
    """
    if value is None:
        return True
    if isinstance(value, str):
        text = value.strip().casefold()
        if not text:
            return True
        return text in {'-', 'n/a', 'na', 'null', 'none', 'không có', 'khong co'}
    return False


def decimal_or_none(value) -> Optional[Decimal]:
    if isinstance(value, Decimal):
        return value
    if isinstance(value, int) and not isinstance(value, bool):
        return Decimal(value)
    return None
