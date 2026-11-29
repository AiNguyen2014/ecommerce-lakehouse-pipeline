"""Build the FULL Gold -> AI recommendation export (no sampling, no category cap).

Reads the local Gold publication frames (gold_frames.json, produced by the Gold
Spark job) and emits a JSON file in the same shape as
``ai_recommendation_laptops_sample_20261120.json`` but with EVERY frame row:
all dim_product, all product_listing, all fact rows, all dims, plus the meta
block the AI sync job expects (``gold_snapshot_id`` included -- provenance for
"giá tại thời điểm Gold").

The sync job (dags/gold_sync/sync.py) is data-driven: it loads whatever
categories this export carries, so "xuất bao nhiêu danh mục là job đổ bấy
nhiêu" -- nothing blocks at laptop.

Usage (from repo root):
    python gold-pilot/export/build_gold_full_export.py [--out D:/.../full.json]

Deterministic: raw frame order is preserved; no random state.
"""
from __future__ import annotations

import argparse
import json
import os
from collections import Counter
from pathlib import Path

FRAMES = Path(__file__).resolve().parents[1] / 'reports' / \
    'gold_v1_prod_20261118_r2_goldbucket' / 'gold_frames.json'

# The 5 datasets the sync job requires + the dims it reads as context.
DATASETS = ['dim_product', 'product_listing', 'fact_product_listing',
            'fact_product_specification', 'fact_product_rating',
            'dim_product_group', 'dim_category', 'dim_retailer', 'dim_date']


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--out', required=True, help='destination JSON path')
    args = parser.parse_args()

    with open(FRAMES, encoding='utf-8') as f:
        frames = json.load(f)

    dump = {
        'export_type': 'gold_ai_recommendation_full',
        'source_gold_table': 'gold_v1_local.gold_v1_prod_20261118_r2.publication_v1',
        'source_snapshot_id': frames['source_snapshot_id'],
        'source_policy_hash': frames['source_policy_hash'],
        'gold_policy_hash': frames['gold_policy_hash'],
        'generated_from': str(FRAMES),
        'note': ('Gold production FULL export for the AI serving store; not live inventory. '
                 'Prices are tied to observed_at (UTC). Ratings are UNVERIFIED and product '
                 'groups are PROVISIONAL. Category set is data-driven: every category '
                 'present in the Gold publication is carried, no allowlist.'),
        'datasets': {name: frames[name] for name in DATASETS},
        'gold_snapshot_id': frames['gold_snapshot_id'],
        'observed_at_timezone': frames.get('observed_at_timezone', 'UTC'),
        'registry_version': None,
        'registry_status': 'PENDING_DE_APPROVAL',
        'metadata_semantics': {
            'gold_snapshot_id': 'Iceberg snapshot ID of the Gold publication table.',
            'source_snapshot_id': 'Iceberg snapshot ID of the Silver source publication.',
            'observed_at_timezone': ('Timezone used for fact_product_listing.observed_at; '
                                     'timestamps are normalized to UTC and serialized without an offset.'),
            'registry_version': ('Not applied to this raw Gold export; the AI sync job stamps '
                                 'the approved registry version when parsing attributes.'),
        },
    }

    out = Path(args.out)
    if out.parent and not out.parent.exists():
        out.parent.mkdir(parents=True)
    with open(out, 'w', encoding='utf-8') as f:
        json.dump(dump, f, ensure_ascii=False)
        f.write('\n')

    per_cat = Counter(p.get('category_code') for p in dump['datasets']['dim_product'])
    current = sum(1 for p in dump['datasets']['dim_product'] if p.get('is_current'))
    current_offers = sum(1 for r in dump['datasets']['fact_product_listing'] if r.get('is_current'))
    print(f'wrote {out} ({out.stat().st_size / 1e6:.1f} MB)  gold_snapshot_id={dump["gold_snapshot_id"]}')
    print(f'dim_product: {len(per_cat)} categories, {sum(per_cat.values())} rows '
          f'(is_current={current}); current offers={current_offers}; '
          f'spec rows={len(dump["datasets"]["fact_product_specification"])}')


if __name__ == '__main__':
    main()
