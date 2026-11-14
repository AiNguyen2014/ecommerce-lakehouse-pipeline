"""Silver v1 preview -> Supabase/WebUI frames (standalone, no Silver code changes).

Decisions this file implements (agreed 2026-11-12):
- A1 exact grouping: a product group is formed only on an EXACT
  (brand, model_number, subcategory) key. No fuzzy matching. Listings with
  no extractable model token stay singleton groups (method SINGLE_LISTING).
  Every group is identity_status='provisional' until a reviewer verifies it.
- B1 spec split: each key of the preserved raw specifications dict becomes
  one row. Values stay verbatim text (no semantic re-derivation). When a
  Silver v2 atomic claim covers the same source key, the claim's typed
  value/unit is used for that row; otherwise normalized_value stays raw.
  confidence_score is NULL everywhere: no independent expected-value pairs
  exist, so no semantic confidence is claimed.

Out of scope here (downstream of Silver): product_embeddings (needs an
embedding service), recommendations, webui_events.

Usage:
    python TLCN/silver_to_supabase.py --input TLCN/outputs/silver_v2_full/products_preview.jsonl

Output: a fresh directory (refused to overwrite) containing one CSV per
Supabase table, deterministic row order, plain UTF-8, plus manifest.json.
"""
from __future__ import annotations

import argparse
import csv
import datetime
import hashlib
import json
import re
import sys
from collections import defaultdict
from decimal import Decimal
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPO_ROOT / 'silver-pilot'))

FRAME_VERSION = 'silver-to-supabase-v1'

# Conservative model token: 1-4 letters + digits, optionally -/.-separated
# segments ('PRT7011L', 'M7200', 'A515-58P-9841'). A bare number or a name
# without digits yields NO model -> stays a singleton. Deliberately A1.
MODEL_RE = re.compile(r'\b([A-Za-z]{1,4}\d(?:[-.]?[A-Za-z0-9]+)*[A-Za-z])\b')


def _load_category_tree():
    """Read only the taxonomy tree from the Silver v2 config."""
    config_path = REPO_ROOT / 'silver-pilot/silver/v2/config/silver_v2.json'
    config = json.loads(config_path.read_text(encoding='utf-8'))
    mains = config['taxonomy']['main_categories']
    rows = []
    for parent in mains:
        rows.append({'category_code': parent['id'],
                    'category_name': parent.get('display_name', parent['id']),
                    'parent_category_code': None, 'level': 0})
        for sub in parent['subcategories']:
            rows.append({'category_code': sub['id'],
                         'category_name': sub['id'].replace('_', ' ').title(),
                         'parent_category_code': parent['id'], 'level': 1})
    return rows


def _extract_model(name: str):
    if not isinstance(name, str):
        return None
    m = MODEL_RE.search(name.strip())
    return m.group(1).upper() if m else None


def _is_number(text):
    try:
        Decimal(text)
        return True
    except Exception:
        return False


def _d2(value):
    return None if value is None else format(Decimal(value), 'f')


class Frames:
    """Accumulator that assigns stable, deterministic surrogate keys."""

    def __init__(self, categories):
        self.categories = []
        cat_keys = {}
        for row in categories:
            cat_keys[row['category_code']] = len(self.categories) + 1
            self.categories.append({**row, 'category_key': cat_keys[row['category_code']]})
        self.category_keys = cat_keys

        self.retailers = []
        self.retailer_keys = {}
        self.listings = []
        self.listing_keys = {}   # (source, item_id, url) -> key
        self.groups = []
        self.group_keys = {}
        self.products = []
        self.product_keys = {}
        self.specs = set()
        self.ratings = set()
        self.dates = set()
        self.snapshot_rows = []
        self.snapshot_cells = set()

    def retailer_key(self, source, marketplace):
        key = (source, marketplace or '')
        if key not in self.retailer_keys:
            self.retailer_keys[key] = len(self.retailers) + 1
            self.retailers.append({'retailer_key': self.retailer_keys[key],
                                   'marketplace': marketplace, 'retailer_name': source,
                                   'is_active': 'TRUE'})
        return self.retailer_keys[key]

    def category_key(self, subcategory):
        if subcategory in self.category_keys:
            return self.category_keys[subcategory]
        return None

    def group_key(self, key):
        """key: (brand, model, subcategory) or ('single', listing_key)."""
        if key not in self.group_keys:
            self.group_keys[key] = len(self.groups) + 1
            single = key[0] == 'single'
            self.groups.append({
                'product_group_key': self.group_keys[key],
                'brand': None if single else key[0],
                'model_number': None if single else key[1],
                'configuration_signature': None,
                'identity_status': 'provisional',
                'match_method': 'SINGLE_LISTING' if single else 'EXACT_BRAND_MODEL',
                'match_confidence': None,
                'canonicalization_version': FRAME_VERSION,
            })
        return self.group_keys[key]

    def product_key(self, key):
        if key not in self.product_keys:
            self.product_keys[key] = len(self.products) + 1
        return self.product_keys[key]

    def listing_key(self, key):
        if key not in self.listing_keys:
            self.listing_keys[key] = len(self.listings) + 1
        return self.listing_keys[key]


def build(input_path: Path, out_dir: Path):
    if out_dir.exists():
        raise SystemExit('refusing to overwrite existing %s (delete it first)' % out_dir)
    in_hash = hashlib.sha256(input_path.read_bytes()).hexdigest()

    categories = _load_category_tree()
    f = Frames(categories)

    by_group = defaultdict(list)      # group_key -> [records]
    by_listing = defaultdict(list)     # (source, item_id, url) -> [records]
    n = 0
    with input_path.open(encoding='utf-8') as handle:
        for line in handle:
            record = json.loads(line)
            n += 1
            source = record.get('source')
            subcat = record.get('category')            # canonical, may be null
            brand = record.get('brand')
            brand_k = brand.strip().casefold() if isinstance(brand, str) and brand.strip() else None
            model = _extract_model(record.get('product_name'))
            gkey = ('single',) if (not brand_k or not model) else (brand_k, model, subcat or '')
            by_group[gkey].append((record, brand_k, model))
            lkey = (source, record.get('item_id'), record.get('product_url'))
            by_listing[lkey].append(record)

    # ---- retailers ------------------------------------------------------
    for members in by_group.values():
        for record, _, _ in members:
            f.retailer_key(record.get('source'), record.get('marketplace'))

    # ---- product groups (A1) + products ---------------------------------
    # A group key is ('single',) for a listing with no brand/model evidence,
    # else (brand, model, subcategory). A 'single' group must NOT be shared
    # between listings, so its identity is widened with the listing key.
    listing_group = {}          # listing key -> group identity
    for lkey, records in by_listing.items():
        last = max(records, key=lambda r: (r.get('crawler_at') or ''))
        brand_k = (last.get('brand') or '').strip().casefold() or None
        model = _extract_model(last.get('product_name'))
        gkey = (brand_k, model, last.get('category') or '') if (brand_k and model) \
            else ('single', lkey)
        listing_group[lkey] = gkey

    members_by_group = defaultdict(list)
    for lkey, gkey in listing_group.items():
        members_by_group[gkey].append(lkey)

    for gkey, lkeys in members_by_group.items():
        gk = f.group_key(gkey)
        records = [r for lk in lkeys for r in by_listing[lk]]
        # Representative = most recent observation with a non-null name.
        named = [r for r in records if r.get('product_name')]
        named.sort(key=lambda r: (r.get('crawler_at') or ''), reverse=True)
        rep = named[0] if named else records[0]
        row = f.groups[gk - 1]
        if gkey[0] != 'single':
            retailers = {by_listing[lk][-1].get('source') for lk in lkeys}
            # A single-retailer group is an exact identity within one shop.
            # A cross-retailer group asserts the shops sell the same product;
            # that assertion is unverified, so no confidence number is claimed.
            row['match_confidence'] = '1.0000' if len(retailers) == 1 else ''
        pk = f.product_key(gkey)
        f.products.append({
            'product_key': pk,
            'product_name': rep.get('product_name'),
            'brand': rep.get('brand'),
            'description': rep.get('description'),
            'image_url': rep.get('image_url'),
            'product_url': rep.get('product_url'),
            'category_key': f.category_key(rep.get('category')),
            'product_group_key': gk,
            'is_active': 'TRUE',
        })

    # ---- listings + snapshots + ratings + specs --------------------------
    for lkey, records in by_listing.items():
        records.sort(key=lambda r: (r.get('crawler_at') or ''))
        first, last = records[0], records[-1]
        source, item_id, url = lkey
        lk = f.listing_key(lkey)
        gkey = listing_group[lkey]
        pk = f.product_key(gkey)
        f.listings.append({
            'listing_key': lk, 'product_key': pk,
            'retailer_key': f.retailer_key(source, last.get('marketplace')),
            'source_item_id': item_id, 'sku': last.get('sku'),
            'product_url': url, 'image_url': last.get('image_url'),
            'first_seen_at': first.get('crawler_at'),
            'last_seen_at': last.get('crawler_at'),
            'is_active': 'TRUE',
        })

        # One snapshot per crawl day per listing (the latest observation of
        # that day). is_current on the last day only.
        by_day = defaultdict(list)
        for r in records:
            day = (r.get('crawler_at') or '')[:10]
            by_day[day].append(r)
        days = sorted(by_day)
        for i, day in enumerate(days):
            obs = by_day[day][-1]
            skey = (lk, day)
            if skey in f.snapshot_cells:
                continue
            f.snapshot_cells.add(skey)
            f.dates.add(day)
            price = obs.get('price')
            if price is None:
                price_status = 'MISSING'
            elif Decimal(price) == 0:
                price_status = 'ZERO'
            else:
                price_status = 'OK'
            stock = obs.get('stock_quantity')
            stock_status = 'UNKNOWN' if stock is None else 'REPORTED'
            f.snapshot_rows.append({
                'listing_observation_key': len(f.snapshot_rows) + 1,
                'listing_key': lk, 'date_key': day.replace('-', ''),
                'crawl_batch_key': 'unknown',
                'observed_at': obs.get('crawler_at'),
                'price': _d2(price), 'original_price': _d2(obs.get('original_price')),
                'discount_percent': _d2(obs.get('discount_percent')),
                'currency': obs.get('currency'), 'condition': obs.get('condition'),
                'stock_quantity': stock, 'is_pre_order': obs.get('is_pre_order'),
                'buying_options': json.dumps(obs.get('buying_options') or [],
                                              ensure_ascii=False),
                'price_status': price_status, 'stock_status': stock_status,
                'data_quality_key': None,
                'is_current': 'TRUE' if i == len(days) - 1 else 'FALSE',
            })

            # Ratings carry the DQ flags verbatim: no scale is approved, so
            # scale status is always UNVERIFIED and normalized_rating is NULL.
            rating = obs.get('rating')
            if rating is None:
                numeric_status = 'ABSENT'
            elif Decimal(rating) < 0:
                numeric_status = 'INVALID'
            else:
                numeric_status = 'NONNEGATIVE_SOURCE_NUMBER'
            review_count = obs.get('review_count')
            if review_count is not None and Decimal(review_count) < 0:
                review_count = None
            f.ratings.add((pk, day.replace('-', ''),
                           f.retailer_key(source, obs.get('marketplace')),
                           _d2(rating), None, review_count,
                           numeric_status, 'UNVERIFIED',
                           rating is not None))

        # Specs: the latest observation's preserved raw dict (B1).
        specs = last.get('specifications') or {}
        unmapped = specs.get('unmapped') or {}
        raw_specs = {}
        for blob in unmapped.values():
            if isinstance(blob, str):
                try:
                    parsed = json.loads(blob)
                    if isinstance(parsed, dict):
                        raw_specs = parsed
                except ValueError:
                    raw_specs = {'<raw_unparsed>': blob}
            elif isinstance(blob, dict):
                raw_specs = blob
            break
        # Atomic claims indexed by source key (claim.raw_path = /specifications/Key).
        claim_by_key = {}
        for attribute_id, claims in (specs.get('attributes') or {}).items():
            for claim in claims:
                path = claim.get('raw_path') or ''
                key = path.split('/')[-1] if path else None
                if key:
                    claim_by_key.setdefault(key, (attribute_id, claim))
        for spec_name, value in raw_specs.items():
            typed = _is_number(str(value)) if value is not None else False
            value_type = 'number' if typed else 'string'
            normalized = value
            attribute_key = None
            unit = None
            if spec_name in claim_by_key:
                attribute_id, claim = claim_by_key[spec_name]
                attribute_key = attribute_id
                if claim.get('number_value') is not None:
                    normalized = claim['number_value']
                    unit = claim.get('unit')
                elif claim.get('text_value') is not None:
                    normalized = claim['text_value']
                    unit = claim.get('unit')
            f.specs.add((pk, attribute_key, spec_name,
                         None if normalized is None else str(normalized),
                         None if value is None else str(value), unit, value_type, source))

    # ---- dim_date ---------------------------------------------------------
    rows = []
    for day in sorted(f.dates):
        y, m, d = day.split('-')
        dt = datetime.date(int(y), int(m), int(d))
        iso = dt.isocalendar()
        rows.append({
            'date_key': int(day.replace('-', '')), 'full_date': day,
            'year': int(y), 'quarter': (int(m) - 1) // 3 + 1, 'month': int(m),
            'week_of_year': iso[1], 'day_of_month': int(d),
            'day_name': dt.strftime('%A'), 'is_weekend': 'TRUE' if dt.weekday() >= 5 else 'FALSE',
        })

    manifest = {
        'version': FRAME_VERSION, 'input_path': str(input_path),
        'input_sha256': in_hash, 'input_records': n,
        'groups': len(f.groups), 'products': len(f.products),
        'listings': len(f.listings), 'snapshots': len(f.snapshot_rows),
        'specs': len(f.specs), 'ratings': len(f.ratings),
        'identity_policy': 'A1_EXACT_BRAND_MODEL_PROVISIONAL',
        'spec_policy': 'B1_VERBATIM_SPLIT_NO_SEMANTIC_CONFIDENCE',
        'out_of_scope': ['product_embeddings', 'recommendations', 'webui_events'],
    }
    out_dir.mkdir(parents=True)
    _write_csv(out_dir / 'retailers.csv', f.retailers,
               ['retailer_key', 'marketplace', 'retailer_name', 'is_active'])
    _write_csv(out_dir / 'categories.csv', f.categories,
               ['category_key', 'parent_category_code', 'category_code', 'category_name',
                 'level'])
    _write_csv(out_dir / 'dim_date.csv', rows,
               ['date_key', 'full_date', 'year', 'quarter', 'month', 'week_of_year',
                'day_of_month', 'day_name', 'is_weekend'])
    _write_csv(out_dir / 'product_groups.csv', f.groups,
               ['product_group_key', 'brand', 'model_number', 'configuration_signature',
                'identity_status', 'match_method', 'match_confidence',
                'canonicalization_version'])
    _write_csv(out_dir / 'products.csv', f.products,
               ['product_key', 'product_name', 'brand', 'description', 'image_url',
                'product_url', 'category_key', 'product_group_key', 'is_active'])
    _write_csv(out_dir / 'product_listings.csv', f.listings,
               ['listing_key', 'product_key', 'retailer_key', 'source_item_id', 'sku',
                'product_url', 'image_url', 'first_seen_at', 'last_seen_at', 'is_active'])
    _write_csv(out_dir / 'product_listing_snapshots.csv', f.snapshot_rows,
               ['listing_observation_key', 'listing_key', 'date_key', 'crawl_batch_key',
                'observed_at', 'price', 'original_price', 'discount_percent', 'currency',
                'condition', 'stock_quantity', 'is_pre_order', 'buying_options',
                'price_status', 'stock_status', 'data_quality_key', 'is_current'])
    _write_csv(out_dir / 'product_specifications.csv',
               sorted(f.specs, key=lambda t: (t[0], t[2], t[1] or '')),
               ['product_key', 'attribute_key', 'spec_name', 'normalized_value',
                'raw_value', 'spec_unit', 'value_type', 'source'],
               tuple_columns=True)
    _write_csv(out_dir / 'product_ratings.csv',
               sorted(f.ratings, key=lambda t: (t[0], t[1], t[2] or 0)),
               ['product_key', 'date_key', 'retailer_key', 'rating_value',
                'normalized_rating', 'review_count', 'rating_numeric_status',
                'rating_scale_status', 'rating_presence'],
               tuple_columns=True)
    (out_dir / 'manifest.json').write_text(
        json.dumps(manifest, ensure_ascii=False, indent=2) + '\n', encoding='utf-8')
    print(json.dumps({k: manifest[k] for k in
                      ('groups', 'products', 'listings', 'snapshots', 'specs',
                       'ratings', 'input_records')}, ensure_ascii=False))
    print('frames written to', out_dir)
    return manifest


def _write_csv(path, rows, fields, tuple_columns=False):
    with path.open('w', encoding='utf-8', newline='') as handle:
        writer = csv.writer(handle)
        writer.writerow(fields)
        for row in rows:
            if tuple_columns:
                writer.writerow([_csv_cell(v) for v in row])
            else:
                writer.writerow([_csv_cell(row.get(k)) for k in fields])


def _csv_cell(value):
    if value is None:
        return ''
    if value is True:
        return 'TRUE'
    if value is False:
        return 'FALSE'
    return str(value)


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--input', type=Path,
                       default=Path('TLCN/outputs/silver_v2_full/products_preview.jsonl'))
    parser.add_argument('--output', type=Path,
                       default=Path('TLCN/outputs/supabase_frames_v1'))
    args = parser.parse_args()
    build(args.input.resolve(), args.output.resolve())
