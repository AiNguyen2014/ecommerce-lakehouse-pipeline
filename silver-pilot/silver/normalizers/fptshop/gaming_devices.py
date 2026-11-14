"""FPT Shop gaming devices: explicit abstention mapping.

The current source/category sample does not provide a validated mapping
contract for gaming-device attributes. This module therefore never emits a
canonical value. It preserves the complete raw product and specification
evidence and marks the record unresolved for later review.

Abstention is a result, not a gap: the record still reaches Silver with its
raw evidence intact and a stated reason.
"""
from __future__ import annotations

from ..common import provenance
from ..common.mapping_support import emit


def normalize_gaming_devices(record, result, dictionary):
    """Keep the validated identity claim while abstaining on gaming specs."""
    brand = record.get('brand')
    if isinstance(brand, str) and brand.strip():
        emit(result, dictionary, attribute_id='manufacturer.brand',
             value=brand.strip(), unit=None, raw_value=brand,
             raw_path='/brand', mapping_id='fs_brand',
             subcategory=result.subtype.get('subcategory'),
             method=provenance.METHOD_DIRECT,
             basis=provenance.BASIS_EXPLICIT_FIELD)
    result.add_unresolved(
        raw_path='/specifications',
        raw_value=record.get('specifications'),
        reason='source_mapping_deferred:insufficient_validated_evidence',
    )
