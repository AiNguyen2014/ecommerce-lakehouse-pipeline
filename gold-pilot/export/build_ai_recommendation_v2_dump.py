"""Build a multi-category Gold production dump for AI adapter testing.

Reads the local Gold publication frames and emits a JSON file shaped like the
existing single-category sample export (exports/ai_recommendation_laptops_sample_20261120.json),
but covering several categories with ~100 products each.

Usage (from repo root):
    python gold-pilot/export/build_ai_recommendation_v2_dump.py [--out D:/ai_recommendation_v2.json]

Deterministic: category order is fixed, product selection is by stable
product_key order within each category. No random state.
"""
from __future__ import annotations

import argparse
import json
import os
import sys
from collections import defaultdict

REPORT_DIR = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))),
                          'reports', 'gold_v1_prod_20261118_r2_goldbucket')
FRAMES = os.path.join(REPORT_DIR, 'gold_frames.json')

# Fixed category order: six Gold categories that each carry >=100
# is_current products (accessories / home_appliances / components are mostly
# superseded rows in the 2026-11-18 publication, so they are skipped here).
CATEGORIES = ['laptop', 'gaming_devices', 'computer_components',
              'computer_monitors', 'office_equipment', 'desktop_computers']
PER_CATEGORY = 100


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--out', default='D:/ai_recommendation_v2.json')
    parser.add_argument('--per-category', type=int, default=PER_CATEGORY)
    parser.add_argument('--categories', nargs='*', default=CATEGORIES)
    args = parser.parse_args()

    with open(FRAMES, encoding='utf-8') as f:
        frames = json.load(f)

    current = [p for p in frames['dim_product'] if p.get('is_current')]
    by_cat = defaultdict(list)
    for p in current:
        by_cat[p.get('category_code')].append(p)

    selected = []
    for cat in args.categories:
        pool = sorted(by_cat.get(cat, []), key=lambda r: r['product_key'])
        if len(pool) < args.per_category:
            print(f'warning: category {cat!r} has {len(pool)} is_current products, '
                  f'less than {args.per_category}; taking all', file=sys.stderr)
        selected.extend(pool[:args.per_category])
    keys = [p['product_key'] for p in selected]
    keyset = set(keys)
    groupset = {p['product_group_key'] for p in selected if p.get('product_group_key')}

    facts = [r for r in frames['fact_product_listing'] if r['product_key'] in keyset]
    spec_facts = [r for r in frames['fact_product_specification'] if r['product_key'] in keyset]
    ratings = [r for r in frames['fact_product_rating'] if r['product_key'] in keyset]
    catset = {p['category_code'] for p in selected}
    groups = [g for g in frames['dim_product_group'] if g['product_group_key'] in groupset]
    cats = [c for c in frames['dim_category']
            if c.get('category_code') in catset
            or (c.get('parent_category_code') and c['parent_category_code'] in catset)]

    dump = {
        'export_type': 'gold_ai_recommendation_sample',
        'sample_size': len(selected),
        'source_gold_table': 'gold_v1_local.gold_v1_prod_20261118_r2.publication_v1',
        'source_snapshot_id': frames['source_snapshot_id'],
        'source_policy_hash': frames['source_policy_hash'],
        'gold_policy_hash': frames['gold_policy_hash'],
        'generated_from': os.path.join('gold-pilot', 'reports', os.path.basename(REPORT_DIR), 'gold_frames.json'),
        'note': ('Gold production snapshot export for adapter testing; not live inventory. '
                 'Prices are tied to observed_at (UTC). Ratings are UNVERIFIED and product groups are PROVISIONAL. '
                 f'Multi-category dump: {", ".join(args.categories)}, '
                 f'{args.per_category} is_current products per category.'),
        'datasets': {
            'dim_product': selected,
            'product_listing': [r for r in frames['product_listing'] if r['product_key'] in keyset],
            'fact_product_listing': facts,
            'fact_product_specification': spec_facts,
            'fact_product_rating': ratings,
            'dim_product_group': groups,
            'dim_category': cats,
            'dim_retailer': frames['dim_retailer'],
            'dim_date': frames['dim_date'],
        },
        'gold_snapshot_id': frames['gold_snapshot_id'],
        'observed_at_timezone': frames['observed_at_timezone'],
        'registry_version': None,
        'registry_status': 'PENDING_DE_APPROVAL',
        'metadata_semantics': {
            'gold_snapshot_id': 'Iceberg snapshot ID of the Gold publication table.',
            'source_snapshot_id': 'Iceberg snapshot ID of the Silver source publication.',
            'observed_at_timezone': ('Timezone used for fact_product_listing.observed_at; '
                                     'timestamps are normalized to UTC and serialized without an offset.'),
            'registry_version': ('Not applied to this raw Gold export; the AI sync job should set the '
                                 'approved registry version when parsing attributes.'),
        },
    }

    per_cat_counts = defaultdict(int)
    for p in selected:
        per_cat_counts[p['category_code']] += 1

    out_dir = os.path.dirname(args.out)
    if out_dir:
        os.makedirs(out_dir, exist_ok=True)
    with open(args.out, 'w', encoding='utf-8') as f:
        json.dump(dump, f, ensure_ascii=False, indent=2)
        f.write('\n')

    print(f'wrote {args.out} ({os.path.getsize(args.out) / 1e6:.1f} MB)')
    print(f'products: {len(selected)}  per category: {dict(sorted(per_cat_counts.items()))}')
    print(f'listings: {len(facts)}  specs: {len(spec_facts)}  ratings: {len(ratings)}  '
          f'groups: {len(groups)}  categories: {len(cats)}')


if __name__ == '__main__':
    main()
