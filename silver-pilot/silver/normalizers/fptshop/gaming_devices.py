"""FPT Shop gaming devices: explicit abstention mapping.

The current source/category sample does not provide a validated mapping
contract for gaming-device attributes. This module therefore never emits a
canonical value. It preserves the complete raw product and specification
evidence and marks the record unresolved for later review.

Abstention is a result, not a gap: the record still reaches Silver with its
raw evidence intact and a stated reason.
"""
from __future__ import annotations


def normalize_gaming_devices(record, result, dictionary):
    """Abstain without guessing a subtype-specific attribute."""
    result.add_unresolved(
        raw_path='/specifications',
        raw_value=record.get('specifications'),
        reason='source_mapping_deferred:insufficient_validated_evidence',
    )
