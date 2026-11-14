"""Minimal registry and record-level orchestration for the Silver MVP.

Failure isolation is the point of this module: a broken record or a broken
source mapping must never abort a batch. Errors are captured on the result
instead of propagating.
"""
from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass, field
from typing import Any, Callable

from .dictionary_adapter import load_dictionary
from .quality_validator import detect_conflicts, detect_duplicates
from .taxonomy import resolve

_REGISTRY: dict[str, Callable] = {}


def register(source: str, normalizer: Callable | None = None):
    """Register a source normalizer.

    Usable as a decorator::

        @register('cellphones')
        def normalize(record, result, dictionary): ...

    or through the mapping-module contract, where ``register_source()``
    returns the callable::

        register('cellphones', mapping.register_source())
    """
    if normalizer is not None:
        _REGISTRY[source] = normalizer
        return normalizer

    def decorator(normalize_callable: Callable):
        _REGISTRY[source] = normalize_callable
        return normalize_callable

    return decorator


def _observation_id(record: dict) -> str:
    payload = json.dumps(record, ensure_ascii=False, sort_keys=True,
                         separators=(',', ':'), default=str)
    return hashlib.sha256(payload.encode('utf-8')).hexdigest()


@dataclass
class NormalizationResult:
    source: str | None
    source_category: str | None
    observation_id: str
    subtype: dict
    product: dict[str, Any] = field(default_factory=dict)
    attributes: dict[str, list] = field(default_factory=dict)
    unresolved: list[dict] = field(default_factory=list)
    rejected: list[dict] = field(default_factory=list)
    issues: list[str] = field(default_factory=list)

    def add_attribute(self, attribute_id: str, value: dict):
        self.attributes.setdefault(attribute_id, []).append(value)

    def add_unresolved(self, *, raw_path: str, raw_value: Any = None, reason: str):
        self.unresolved.append({'raw_path': raw_path, 'raw_value': raw_value,
                                'reason': reason})

    def add_rejected(self, *, raw_path: str, raw_value: Any = None, reason: str):
        self.rejected.append({'raw_path': raw_path, 'raw_value': raw_value,
                              'reason': reason})

    def as_dict(self) -> dict:
        conflicts = detect_conflicts(self.attributes)
        duplicates = detect_duplicates(self.attributes)
        if self.rejected:
            quality_status = 'REJECT'
        elif conflicts or duplicates:
            quality_status = 'WARNING'
        elif self.unresolved:
            quality_status = 'UNRESOLVED'
        else:
            quality_status = 'PASS'
        raw_specs = self.product.get('_raw_specifications')
        # Product fields: the source record's fields, but ``specifications``
        # is replaced by the SPEC struct that the v2 publication contract
        # requires (attributes + unmapped). The raw specification map is the
        # single source of ``unmapped`` — it is never dropped.
        product = {k: v for k, v in self.product.items()
                   if k != '_raw_specifications'}
        product['specifications'] = {
            'attributes': self.attributes,
            'unmapped': {'/specifications': json.dumps(
                raw_specs, ensure_ascii=False, separators=(',', ':'),
                default=str)},
        }
        raw_description = self.product.get('_raw_description')
        if raw_description is not None:
            product['specifications']['unmapped']['/description'] = json.dumps(
                raw_description, ensure_ascii=False, separators=(',', ':'),
                default=str)
        return {
            'product': product,
            'observation_id': self.observation_id,
            'subtype': self.subtype,
            'unresolved': self.unresolved,
            'rejected': self.rejected,
            'issues': self.issues,
            'quality': {
                'status': quality_status,
                'normalized_values': sum(len(v) for v in self.attributes.values()),
                'unresolved_values': len(self.unresolved),
                'rejected_values': len(self.rejected),
                'conflicts': conflicts,
                'duplicates': duplicates,
            },
        }


def _load_source(source: str | None):
    if not source:
        return None
    if source not in _REGISTRY:
        try:
            module = __import__('normalizers.%s.mapping' % source,
                                fromlist=['register_source'])
            register_source = getattr(module, 'register_source', None)
            if register_source is not None:
                normalizer = register_source()
                if normalizer is not None:
                    _REGISTRY[source] = normalizer
        except Exception:
            return None
    return _REGISTRY.get(source)


def normalize_record(record: dict, *, config: dict | None = None,
                     dictionary=None) -> NormalizationResult:
    """Normalize one Bronze record, isolating record-level failures."""
    if not isinstance(record, dict):
        return NormalizationResult(
            None, None, _observation_id({'invalid': repr(record)}),
            {'subcategory': None, 'tier': 'TIER_3_INSUFFICIENT',
             'method': 'ERROR', 'evidence': [], 'reason': 'record:not_object'},
            issues=['record:not_object'])

    source = record.get('source')
    category = record.get('category')
    dictionary = dictionary or load_dictionary()
    if config is None:
        try:
            from .dictionary_adapter import V2_CONFIG_DEFAULT
            config = json.loads(V2_CONFIG_DEFAULT.read_text(encoding='utf-8'))
        except Exception:
            config = None

    observation_id = _observation_id(record)
    subtype = resolve(record, dictionary, config)
    product = dict(record)
    product['_raw_specifications'] = record.get('specifications')
    product['_raw_description'] = record.get('description')
    result = NormalizationResult(source, category, observation_id, subtype,
                                 product=product)

    normalizer = _load_source(source)
    if normalizer is None:
        result.add_unresolved(raw_path='/specifications',
                              raw_value=record.get('specifications'),
                              reason='no_source_normalizer')
        return result

    try:
        normalizer(record, result, dictionary)
    except Exception as exc:
        result.issues.append('normalizer:%s:%s' % (type(exc).__name__, exc))
        result.add_unresolved(raw_path='/specifications',
                              raw_value=record.get('specifications'),
                              reason='source_normalizer_error')
    return result


def registered_sources() -> list:
    return sorted(_REGISTRY)
