"""Thin adapter over the existing frozen Silver v2 canonical dictionary.

This module does NOT copy any attribute definitions. It loads the live
``silver_v2.json`` and exposes a read-only, type-checked view so that
normalizers can ask questions of the canonical schema without a second
dictionary of their own.

The adapter degrades gracefully (an ``EmptyDictionary``) if the v2 config is
not present, so the framework can still be exercised standalone.
"""
from __future__ import annotations

import json
from pathlib import Path
from typing import Any, Optional

V2_CONFIG_DEFAULT = Path(__file__).resolve().parents[2] / 'v2' / 'config' / 'silver_v2.json'


class EmptyDictionary:
    """Fallback when the v2 config cannot be loaded: nothing is defined."""

    def all_ids(self): return []
    def legacy_ids(self): return []
    def alias_targets(self): return {}
    def has(self, attribute_id): return False
    def get(self, attribute_id): return None
    def data_type(self, attribute_id): return None
    def canonical_unit(self, attribute_id): return None
    def applies_to(self, attribute_id, subcategory): return False
    def is_universal(self, attribute_id): return False
    def classification_rules(self): return {}
    def main_categories(self): return []

    def resolved(self):
        return False

    def subcategory_ids(self):
        return set()


class DictionaryAdapter:
    def __init__(self, config: dict):
        self._config = config
        self._attributes = {a['attribute_id']: a for a in config['dictionary']['attributes']}
        self._legacy = set(config['dictionary']['legacy_attribute_ids'])
        self._alias = {a['attribute_id']: a.get('compatibility_alias_of', a['attribute_id'])
                       for a in config['dictionary']['attributes']}
        self._subtypes = {s['id'] for p in config['taxonomy']['main_categories'] for s in p['subcategories']}
        self._rules = {r['target_subcategory']: r for r in config['taxonomy']['classification_rules']}

    # --- attribute lookups -------------------------------------------------
    def all_ids(self): return sorted(self._attributes)
    def legacy_ids(self): return sorted(self._legacy)
    def alias_targets(self): return dict(self._alias)

    def has(self, attribute_id):
        return attribute_id in self._attributes

    def get(self, attribute_id):
        return self._attributes.get(attribute_id)

    def data_type(self, attribute_id):
        a = self._attributes.get(attribute_id)
        return a['data_type'] if a else None

    def canonical_unit(self, attribute_id):
        a = self._attributes.get(attribute_id)
        return a['canonical_unit'] if a else None

    def applies_to(self, attribute_id, subcategory):
        """Strict dictionary scope: an attribute only fires for the
        subcategories it is explicitly applicable to. ``None`` subcategory
        (unresolved taxonomy) never qualifies."""
        if subcategory is None:
            return False
        a = self._attributes.get(attribute_id)
        if a is None:
            return False
        return subcategory in set(a['applicable_subcategories'])

    def is_universal(self, attribute_id):
        """True when the attribute applies to every subcategory.

        Universal attributes (brand, model, weight, ...) are safe to populate
        even when the subtype is unresolved, because their scope does not
        depend on the product type. This is what the MVP allows: P0 identity
        fields stay independent of subtype resolution.
        """
        a = self._attributes.get(attribute_id)
        if a is None:
            return False
        return set(a['applicable_subcategories']) == self._subtypes

    # --- taxonomy / classification ----------------------------------------
    def classification_rules(self):
        return dict(self._rules)

    def main_categories(self):
        return self._config['taxonomy']['main_categories']

    def subcategory_ids(self):
        return self._subtypes

    def resolved(self):
        return True

    # introspection used by the audit report
    @property
    def attribute_count(self):
        return len(self._attributes)


def load_dictionary(config_path: Optional[Path] = None) -> Any:
    """Load the v2 dictionary. Returns an EmptyDictionary if unavailable."""
    path = config_path or V2_CONFIG_DEFAULT
    try:
        config = json.loads(Path(path).read_text(encoding='utf-8'))
        _sanity(config)
        return DictionaryAdapter(config)
    except Exception:
        return EmptyDictionary()


def _sanity(config):
    # Refuse to build an adapter on a config whose dictionary/taxonomy has
    # drifted from the v2 contract; the v2 module enforces this independently.
    required = {'version', 'taxonomy', 'dictionary', 'units'}
    missing = required - set(config)
    if missing:
        raise ValueError('dictionary:missing_sections:%s' % sorted(missing))
