"""Gold v1 deterministic key contract.

Keys are lowercase SHA-256 hex of a canonical string built from a stable
business tuple plus the table and Gold key-contract version. No surrogate
identity is ever derived from row position, Spark partition order, or a
database-generated sequence, so Gold can be reproduced exactly from the same
business inputs and the same Gold contract.

Consumers keep the natural key columns alongside the hash so that any key can
be re-derived and audited independently of the Gold publication.

The canonical tuple is encoded as a compact JSON array (sorted object keys,
explicit null, UTF-8) to give one stable, type-aware serialization that both
Spark workers and host tests can reproduce.
"""
from __future__ import annotations

import hashlib
import json
from typing import Sequence

# Bump this only when the key contract itself changes (new fields enter a
# tuple, or canonicalization rules change). A new version must use a new Gold
# namespace, never mutate a published one.
KEY_VERSION = 'gold-v1'


def _canonical(value):
    """Type-aware canonicalization of one tuple element.

    - None stays None (explicit null, never coerced to empty string).
    - str is NFC-normalized, trimmed, then case-folded.
    - dict keys are sorted; arrays keep their semantic (input) order.
    - Decimal/int/float/bool pass through to JSON with stable formatting.
    """
    if value is None:
        return None
    if isinstance(value, str):
        import unicodedata
        return unicodedata.normalize('NFC', value).strip().casefold()
    if isinstance(value, dict):
        return {k: _canonical(v) for k, v in sorted(value.items())}
    if isinstance(value, (list, tuple)):
        return [_canonical(v) for v in value]
    return value


def canonical_json(elements: Sequence) -> str:
    """Stable JSON text for a business tuple (nulls explicit, UTF-8)."""
    return json.dumps([_canonical(e) for e in elements],
                      ensure_ascii=False, separators=(',', ':'))


def key(table: str, elements: Sequence) -> str:
    """Lowercase SHA-256 hex of `KEY_VERSION|table|canonical_business_tuple`."""
    payload = '|'.join([KEY_VERSION, table, canonical_json(elements)])
    return hashlib.sha256(payload.encode('utf-8')).hexdigest()


def key_date(full_date: str) -> str:
    """dim_date key: stable on the ISO date itself."""
    return key('dim_date', [full_date])


def key_category(category_code: str) -> str:
    return key('dim_category', [category_code])


def key_retailer(source: str, marketplace: str) -> str:
    return key('dim_retailer', [source, marketplace or ''])


def key_group(brand: str, model: str, category_code: str,
              singleton_listing_id=None) -> str:
    """A1 exact group key. A single-listing group widens its identity with the
    listing id so that two unknown products never share a group."""
    elements = [brand, model, category_code or '']
    if singleton_listing_id is not None:
        elements.append(singleton_listing_id)
    return key('product_group', elements)


def key_product(listing_id: str, valid_from, observation_id: str) -> str:
    """dim_product SCD2 version key: one version per (listing, effective time)."""
    return key('dim_product', [listing_id, str(valid_from), observation_id])


def key_listing(listing_id: str, crawl_day: str, observation_id: str) -> str:
    """fact_product_listing grain: one row per listing per crawl day."""
    return key('fact_product_listing', [listing_id, crawl_day, observation_id])


def key_spec(product_key: str, attribute_id, raw_path: str, value_hash: str) -> str:
    return key('fact_product_specification',
               [product_key, attribute_id, raw_path or '', value_hash or ''])


def key_rating(listing_id: str, crawl_day: str, retailer_key: str,
               observation_id: str) -> str:
    return key('fact_product_rating', [listing_id, crawl_day, retailer_key,
                                       observation_id])
