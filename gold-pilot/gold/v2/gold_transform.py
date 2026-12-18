"""Pure Gold row-building helpers.

The Spark orchestration layer supplies a pinned Silver OBSERVATION frame. This
module contains the policy-bearing, deterministic transformations that can be
unit-tested without a Spark JVM. It deliberately keeps Silver's raw and DQ
semantics visible: unknown taxonomy stays UNKNOWN, ratings are never rescaled,
and unverified claims are not promoted into recommendation-ready facts.
"""
from __future__ import annotations

import datetime as dt
import hashlib
import json
import re
from collections import defaultdict
from decimal import Decimal, InvalidOperation

from . import gold_keys

MODEL_RE = re.compile(r'\b([A-Za-z]{1,4}\d(?:[-.]?[A-Za-z0-9]+)*[A-Za-z])\b')


def norm(value):
    if value is None:
        return None
    import unicodedata
    return unicodedata.normalize('NFC', str(value)).strip().casefold() or None


def extract_model(name):
    match = MODEL_RE.search(name.strip()) if isinstance(name, str) else None
    return match.group(1).upper() if match else None


def iso_day(stamp):
    if stamp is None:
        return None
    if hasattr(stamp, 'date'):
        return stamp.date().isoformat()
    text = str(stamp).replace('Z', '+00:00')
    return dt.datetime.fromisoformat(text).date().isoformat()


def _taxonomies(config):
    """Return category rows and code -> parent map from Silver config."""
    rows, parents = [], {}
    for parent in config['taxonomy']['main_categories']:
        pcode = parent['id']
        rows.append({'category_code': pcode,
                     'category_name': parent.get('display_name', pcode),
                     'parent_category_code': None, 'category_level': 0,
                     'category_status': 'CONFIGURED_UNVERIFIED', 'category_path': pcode})
        for child in parent['subcategories']:
            code = child['id']
            parents[code] = pcode
            rows.append({'category_code': code,
                         'category_name': code.replace('_', ' ').title(),
                         'parent_category_code': pcode, 'category_level': 1,
                         'category_status': 'CONFIGURED_UNVERIFIED',
                         'category_path': f'{pcode}/{code}'})
    return rows, parents


def build_categories(config, observed_codes=()):
    rows, _ = _taxonomies(config)
    known = {r['category_code'] for r in rows}
    for code in sorted({c for c in observed_codes if c and c not in known}):
        rows.append({'category_code': code, 'category_name': code,
                     'parent_category_code': None, 'category_level': None,
                     'category_status': 'UNKNOWN', 'category_path': code})
    for row in rows:
        row['category_key'] = gold_keys.key_category(row['category_code'])
        row['parent_category_key'] = (gold_keys.key_category(row['parent_category_code'])
                                      if row['parent_category_code'] else None)
    return sorted(rows, key=lambda r: (r['category_level'] is None,
                                      r['category_level'] or 0,
                                      r['category_code']))


def _price_status(value):
    if value is None:
        return 'MISSING'
    try:
        return 'ZERO' if Decimal(str(value)) == 0 else 'OK'
    except (InvalidOperation, ValueError):
        return 'INVALID'


def _taxonomy_status(observation):
    raw = observation.get('classification_json')
    if isinstance(raw, str):
        try:
            raw = json.loads(raw)
        except (TypeError, ValueError):
            raw = None
    if isinstance(raw, dict):
        reason = raw.get('reason')
        if reason == 'SOURCE_CATEGORY_PROVISIONAL':
            return 'PROVISIONAL'
        if raw.get('subcategory'):
            return 'CORROBORATED'
    return 'UNKNOWN'


def _rating_status(value):
    if value is None:
        return 'ABSENT'
    try:
        return 'INVALID' if Decimal(str(value)) < 0 else 'NONNEGATIVE_SOURCE_NUMBER'
    except (InvalidOperation, ValueError):
        return 'INVALID'


def _raw_specs(product):
    specs = product.get('specifications') or {}
    raw = {}
    unmapped = specs.get('unmapped') or {}
    blob = unmapped.get('/specifications')
    if isinstance(blob, str):
        try:
            parsed = json.loads(blob)
            raw = parsed if isinstance(parsed, dict) else {'<raw_unparsed>': blob}
        except (TypeError, ValueError):
            raw = {'<raw_unparsed>': blob}
    elif isinstance(blob, dict):
        raw = blob
    return specs, raw


def _claim_index(specs):
    result = {}
    for attribute_id, claims in (specs.get('attributes') or {}).items():
        for claim in claims or []:
            path = claim.get('raw_path') or ''
            source_name = path.rsplit('/', 1)[-1] if path else None
            if source_name and source_name not in result:
                result[source_name] = (attribute_id, claim)
    return result


def _value_hash(value):
    return hashlib.sha256(json.dumps(value, ensure_ascii=False, sort_keys=True,
                                     separators=(',', ':')).encode()).hexdigest()


def _ordered_latest(records):
    return sorted(records, key=lambda r: (str(r.get('crawler_at') or ''),
                                           str(r.get('observation_id') or '')))


def validate_records(records):
    """Reject non-OBSERVATION, invalid, or duplicate-observation inputs."""
    records = list(records)
    if any(r.get('record_type') != 'OBSERVATION' for r in records):
        raise ValueError('gold:non_observation_input')
    if any(not r.get('valid') for r in records):
        raise ValueError('gold:invalid_or_quarantine_input')
    if len({r.get('observation_id') for r in records}) != len(records):
        raise ValueError('gold:duplicate_observation_id')
    return records


def listing_results(listing_id, source_records, *, config, source_snapshot_id,
                    source_policy_hash):
    """Per-listing Gold derivation; pure, deterministic and Spark-executable.

    This is the only place per-listing rows are produced. It takes the full
    observation history of one listing and returns a compact result dict that
    carries no raw observations: one dim_product + one product_listing row,
    that listing's daily fact/rating rows, its specification rows, plus the
    retailer/group/dim-date facts and the observed category codes. The
    Spark layer calls it inside a groupByKey so 100k+ observations are
    aggregated per partition on the executors instead of being collected
    into the driver, and only these compact results cross the wire.
    """
    source_records = list(source_records)
    if not source_records:
        raise ValueError('gold:empty_listing_input')
    validate_records(source_records)
    ordered = _ordered_latest(source_records)
    current_candidates = [record for record in source_records if record.get('is_current')]
    if len(current_candidates) > 1:
        raise ValueError('gold:multiple_current_observations_for_listing')
    latest = current_candidates[0] if current_candidates else ordered[-1]
    product = latest.get('product') or {}
    source, marketplace = product.get('source'), product.get('marketplace')
    retailer_key = gold_keys.key_retailer(source, marketplace)
    category_code = product.get('category') or 'UNKNOWN'
    brand_norm = norm(product.get('brand'))
    model = extract_model(product.get('product_name'))
    singleton = not brand_norm or not model
    group_key = gold_keys.key_group(brand_norm, model, category_code,
                                    listing_id if singleton else None)
    group = {
        'product_group_key': group_key,
        'brand': brand_norm if not singleton else None,
        'model_number': model if not singleton else None,
        'category_code': category_code, 'identity_status': 'PROVISIONAL',
        'match_method': 'SINGLE_LISTING' if singleton else 'EXACT_BRAND_MODEL_HEURISTIC',
        'match_confidence': None, 'canonicalization_version': gold_keys.KEY_VERSION,
        'source_snapshot_id': source_snapshot_id,
    }
    retailer = {
        'retailer_key': retailer_key, 'source': source,
        'marketplace': marketplace or '', 'retailer_name': source,
        'is_active': True, 'source_snapshot_id': source_snapshot_id,
    }
    first = ordered[0]
    valid_from = first.get('product', {}).get('crawler_at') or first.get('crawler_at')
    product_key = gold_keys.key_product(listing_id, valid_from,
                                        first.get('observation_id'))
    current_observation = latest
    current_product = current_observation.get('product') or {}
    is_current = bool(current_observation.get('is_current'))
    product_row = {
        'product_key': product_key, 'listing_id': listing_id,
        'product_group_key': group_key, 'product_name': current_product.get('product_name'),
        'brand': current_product.get('brand'), 'description': current_product.get('description'),
        'image_url': current_product.get('image_url'), 'product_url': current_product.get('product_url'),
        'category_code': current_product.get('category') or 'UNKNOWN',
        'taxonomy_status': _taxonomy_status(current_observation),
        'valid_from': valid_from, 'valid_to': None, 'is_current': is_current,
        'is_active': is_current,
        'observation_id': current_observation.get('observation_id'),
        'source_snapshot_id': source_snapshot_id, 'source_policy_hash': source_policy_hash,
    }
    listing = {
        'listing_key': listing_id, 'listing_id': listing_id, 'product_key': product_key,
        'retailer_key': retailer_key, 'source_item_id': current_product.get('item_id'),
        'sku': current_product.get('sku'), 'product_url': current_product.get('product_url'),
        'image_url': current_product.get('image_url'),
        'first_seen_at': first.get('product', {}).get('crawler_at'),
        'last_seen_at': current_product.get('crawler_at'), 'is_active': is_current,
    }
    listing_facts = []
    ratings = []
    dates = {}
    days = defaultdict(list)
    for record in ordered:
        p = record.get('product') or {}
        day = iso_day(p.get('crawler_at') or record.get('event_time'))
        if day:
            days[day].append(record)
    for day in sorted(days):
        current_day = [record for record in days[day] if record.get('is_current')]
        if len(current_day) > 1:
            raise ValueError('gold:multiple_current_observations_for_listing_day')
        obs = current_day[0] if current_day else _ordered_latest(days[day])[-1]
        p = obs.get('product') or {}
        date_key = gold_keys.key_date(day)
        dates[day] = {'date_key': date_key, 'full_date': day}
        fact_key = gold_keys.key_listing(listing_id, day, obs.get('observation_id'))
        listing_facts.append({
            'listing_observation_key': fact_key, 'listing_key': listing_id,
            'product_key': product_key, 'date_key': date_key,
            'crawl_batch_key': obs.get('batch_id') or 'unknown',
            'observed_at': p.get('crawler_at') or obs.get('event_time'),
            'observation_id': obs.get('observation_id'), 'price': p.get('price'),
            'original_price': p.get('original_price'), 'discount_percent': p.get('discount_percent'),
            'currency': p.get('currency'), 'condition': p.get('condition'),
            'stock_quantity': p.get('stock_quantity'), 'is_pre_order': p.get('is_pre_order'),
            'buying_options': p.get('buying_options') or [],
            'price_status': _price_status(p.get('price')),
            'stock_status': 'UNKNOWN' if p.get('stock_quantity') is None else 'REPORTED',
            'data_quality_key': None,
            'is_current': bool(obs.get('is_current')),
            'source_snapshot_id': source_snapshot_id,
        })
        rating = p.get('rating')
        review_count = p.get('review_count')
        if review_count is not None and review_count < 0:
            review_count = None
        ratings.append({
            'rating_key': gold_keys.key_rating(listing_id, day, retailer_key,
                                               obs.get('observation_id')),
            'product_key': product_key, 'date_key': date_key, 'retailer_key': retailer_key,
            'listing_id': listing_id, 'observation_id': obs.get('observation_id'),
            'rating_value': rating, 'normalized_rating': None,
            'review_count': review_count, 'rating_numeric_status': _rating_status(rating),
            'rating_scale_status': 'UNVERIFIED', 'rating_presence': rating is not None,
            'source_snapshot_id': source_snapshot_id,
        })
    specs, raw_specs = _raw_specs(current_product)
    claims = _claim_index(specs)
    claim_rows = {}
    claim_payload = (specs.get('unmapped') or {}).get('/specification_claims')
    if isinstance(claim_payload, str):
        try:
            claim_payload = json.loads(claim_payload)
        except (TypeError, ValueError):
            claim_payload = None
    if isinstance(claim_payload, list):
        claim_rows = {row.get('source_key'): row for row in claim_payload
                      if isinstance(row, dict) and row.get('source_key')}
    # Keep every raw top-level claim and carry the exact JSON pointer when the
    # Silver claim inventory provides it. Mapped claims retain normalized values;
    # unmapped claims remain consumable as raw facts instead of disappearing.
    specifications_by_key = {}
    for spec_name, raw_value in sorted(raw_specs.items()):
        attribute_id, claim = claims.get(spec_name, (None, None))
        inventory = claim_rows.get(spec_name, {})
        normalized = raw_value
        unit = None
        if claim:
            if claim.get('number_value') is not None:
                normalized, unit = claim['number_value'], claim.get('unit')
            elif claim.get('text_value') is not None:
                normalized, unit = claim['text_value'], claim.get('unit')
        raw_path = inventory.get('raw_path') or f'/specifications/{spec_name}'
        product_spec_key = gold_keys.key_spec(product_key, attribute_id,
                                              raw_path, _value_hash(raw_value))
        specifications_by_key.setdefault(product_spec_key, {
            'product_spec_key': product_spec_key,
            'product_key': product_key, 'attribute_key': attribute_id,
            'spec_name': spec_name, 'raw_path': raw_path,
            'normalized_value': None if normalized is None else str(normalized),
            'raw_value': None if raw_value is None else str(raw_value), 'spec_unit': unit,
            'value_type': 'number' if isinstance(normalized, (int, float, Decimal)) else 'string',
            'mapping_status': inventory.get('status', 'MAPPED' if claim else 'UNMAPPED'),
            'source': source, 'confidence_score': None,
            'observation_id': current_observation.get('observation_id'),
            'source_snapshot_id': source_snapshot_id,
        })
    specifications = list(specifications_by_key.values())
    return {
        'product': product_row, 'listing': listing,
        'retailer': retailer, 'group': group,
        'listing_facts': listing_facts, 'ratings': ratings,
        'specifications': specifications,
        'dates': dates,
        'category_codes': [p.get('category') for p in (r.get('product') or {} for r in ordered) if p.get('category')],
    }


def merge_listing_results(results, config, *, source_snapshot_id, source_policy_hash):
    """Merge compact per-listing results into the deterministic Gold frames.

    Pure and driver-safe: it only ever receives the aggregated
    ``listing_results`` output, never the raw observations.
    """
    categories, _ = _taxonomies(config)
    observed_codes = [code for result in results for code in result['category_codes']]
    categories = build_categories(config, observed_codes)
    cat_by_code = {r['category_code']: r for r in categories}

    retailers = {}
    groups = {}
    products = []
    listings = []
    listing_facts = []
    specifications = []
    ratings = []
    dates = {}
    for result in results:
        retailer = dict(result['retailer'])
        retailers[(retailer['source'], retailer['marketplace'])] = retailer
        group = dict(result['group'])
        groups[group['product_group_key']] = group
        product = dict(result['product'])
        current_cat = cat_by_code.get(product['category_code']) or cat_by_code.get('UNKNOWN')
        product['category_key'] = current_cat['category_key'] if current_cat else None
        products.append(product)
        listings.append(dict(result['listing']))
        listing_facts.extend(result['listing_facts'])
        ratings.extend(result['ratings'])
        specifications.extend(result['specifications'])
        for day, row in result['dates'].items():
            dates[day] = row

    for day, row in dates.items():
        date = dt.date.fromisoformat(day)
        iso = date.isocalendar()
        row.update(year=date.year, quarter=(date.month - 1) // 3 + 1, month=date.month,
                   week_of_year=iso.week, day_of_month=date.day, day_name=date.strftime('%A'),
                   is_weekend=date.weekday() >= 5,
                   date_yyyymmdd=int(day.replace('-', '')))
    return {
        'dim_date': sorted(dates.values(), key=lambda r: r['full_date']),
        'dim_category': categories, 'dim_retailer': sorted(retailers.values(), key=lambda r: r['retailer_key']),
        'dim_product_group': sorted(groups.values(), key=lambda r: r['product_group_key']),
        'dim_product': sorted(products, key=lambda r: r['product_key']),
        'product_listing': sorted(listings, key=lambda r: r['listing_key']),
        'fact_product_listing': sorted(listing_facts, key=lambda r: r['listing_observation_key']),
        'fact_product_specification': sorted(specifications, key=lambda r: r['product_spec_key']),
        'fact_product_rating': sorted(ratings, key=lambda r: r['rating_key']),
    }


def transform(records, config, *, source_snapshot_id, source_policy_hash):
    """Transform Python dict observations into Gold frame dictionaries.

    Host/test entry point: groups valid observations by listing_id and runs
    the same per-listing derivation the Spark path uses. The input records
    must already be pinned and valid.
    """
    records = validate_records(records)
    by_listing = defaultdict(list)
    for record in records:
        listing_id = record.get('listing_id')
        if not listing_id:
            continue
        by_listing[listing_id].append(record)
    results = [listing_results(listing_id, source_records,
                              config=config,
                              source_snapshot_id=source_snapshot_id,
                              source_policy_hash=source_policy_hash)
               for listing_id, source_records in sorted(by_listing.items())]
    return merge_listing_results(results, config,
                                source_snapshot_id=source_snapshot_id,
                                source_policy_hash=source_policy_hash)
