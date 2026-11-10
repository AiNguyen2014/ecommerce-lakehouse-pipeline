"""Provenance records for normalized values.

The atomic-value shape mirrors Silver v2's ``core.atomic_value()`` exactly so
that the output can be merged into the existing ``specifications.attributes``
map without introducing a second provenance model.

Four additive keys carry what v2 has no place for:
``normalization_method``, ``status``, ``validation`` and ``basis``.
"""
from __future__ import annotations

import hashlib
import json
from decimal import Decimal
from typing import Any, Optional

# Normalization methods (task section 6).
METHOD_DIRECT = 'DIRECT_MAPPING'
METHOD_ALIAS = 'ALIAS_MAPPING'
METHOD_REGEX = 'REGEX_EXTRACTION'
METHOD_RULE = 'RULE_BASED_EXTRACTION'
METHOD_UNRESOLVED = 'UNRESOLVED'

# Processing status.
STATUS_NORMALIZED = 'NORMALIZED'
STATUS_UNRESOLVED = 'UNRESOLVED'
STATUS_REJECTED = 'REJECTED'

# Validation results.
VALIDATION_PASS = 'PASS'
VALIDATION_WARNING = 'WARNING'
VALIDATION_REJECT = 'REJECT'

# Evidence basis for a normalized value. These replace a pseudo-quantitative
# confidence score: each states WHY the value was accepted.
BASIS_EXPLICIT_FIELD = 'EXPLICIT_SOURCE_FIELD'
BASIS_DECLARED_UNIT = 'DECLARED_UNIT_AND_SCALE'
BASIS_KEY_ROLE = 'KEY_ROLE_EVIDENCE'
BASIS_DESCRIPTION_LABEL = 'DESCRIPTION_LABEL_EVIDENCE'
BASIS_ALIAS_CLUSTER = 'ALIAS_CLUSTER'


def json_text(value: Any) -> str:
    """Serialize a raw value the way v2 does, so raw evidence is comparable."""
    if isinstance(value, Decimal):
        return str(value)
    return json.dumps(value, ensure_ascii=False, allow_nan=False, separators=(',', ':'))


def relationship_id(observation_id: str, raw_path: str, mapping_id: str) -> str:
    payload = json.dumps([observation_id, raw_path, mapping_id],
                         ensure_ascii=False, separators=(',', ':'))
    return hashlib.sha256(payload.encode('utf-8')).hexdigest()


def atomic_value(*, attribute_id: str, value: Any, unit: Optional[str],
                 raw_value: Any, raw_path: str, mapping_id: str,
                 observation_id: str, source: str, source_category: str,
                 schema_version: int = 1, input_sha256: Optional[str] = None,
                 normalization_method: str = METHOD_DIRECT,
                 status: str = STATUS_NORMALIZED,
                 validation: str = VALIDATION_PASS,
                 basis: Optional[str] = None,
                 qualifier: Optional[str] = None,
                 original_unit: Optional[str] = None,
                 relationship: Optional[str] = None) -> dict:
    """Build one atomic value record.

    The value is placed in exactly one of ``text_value`` / ``number_value`` /
    ``boolean_value``; a numeric value is never also carried as text.
    """
    number = value if type(value) is int or isinstance(value, Decimal) else None
    text = value if isinstance(value, str) else None
    boolean = value if type(value) is bool else None
    if number is not None and isinstance(value, Decimal):
        if not value.is_finite():
            raise ValueError('attribute:nonfinite_decimal')
        if abs(value) >= Decimal(10) ** 24:
            raise ValueError('attribute:decimal_out_of_range')
        if value.quantize(Decimal('0.000001')) != value:
            raise ValueError('attribute:unsupported_decimal_precision')
    return {
        # --- v2 compatible core ---
        'text_value': text,
        'number_value': number,
        'boolean_value': boolean,
        'unit': unit,
        'qualifier': qualifier,
        'raw_value': json_text(raw_value),
        'raw_path': raw_path,
        'original_unit': original_unit,
        'relationship_id': relationship or relationship_id(observation_id, raw_path, mapping_id),
        'mapping_id': mapping_id,
        'observation_id': observation_id,
        'source': source,
        'source_category': source_category,
        'schema_version': schema_version,
        'input_sha256': input_sha256,
        # --- additive keys ---
        'attribute_id': attribute_id,
        'normalization_method': normalization_method,
        'status': status,
        'validation': validation,
        'basis': basis,
    }
