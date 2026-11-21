"""Export a pinned Gold frame dump into deterministic CSV frames for Supabase.

The input is ``gold_frames.json`` produced by the Gold Spark job
(``gold-pilot/gold/jobs/gold_v1.py --output <dir>``). This host-side step is
pure: it reshapes the already-keyed Gold frames into the CSV column plans the
Supabase loader expects, in a fresh directory. No key is re-derived here;
the deterministic SHA-256 keys travel with the Gold publication itself.

The exporter never writes to the three AI tables
(``product_embeddings``, ``recommendations``, ``webui_events``); those stay
empty until the AI/WebUI pipelines fill them.

Usage:
    python gold-pilot/export/gold_to_supabase.py \
        --input <gold-output-dir>/gold_frames.json \
        --out TLCN/outputs/gold_frames_v1/<run>
"""
from __future__ import annotations

import argparse
import csv
import hashlib
import json
from pathlib import Path

FRAME_VERSION = 'gold-to-supabase-v1'

CSV_PLAN = {
    'retailers.csv': ('dim_retailer',
                      ['retailer_key', 'marketplace', 'retailer_name', 'is_active']),
    'categories.csv': ('dim_category',
                       ['category_key', 'parent_category_key', 'category_code',
                        'category_name', 'category_status', 'category_level',
                        'category_path']),
    'dim_date.csv': ('dim_date',
                     ['date_key', 'date_yyyymmdd', 'full_date', 'year', 'quarter',
                      'month', 'week_of_year', 'day_of_month', 'day_name',
                      'is_weekend']),
    'product_groups.csv': ('dim_product_group',
                           ['product_group_key', 'brand', 'model_number',
                            'category_code', 'identity_status', 'match_method',
                            'match_confidence', 'canonicalization_version']),
    'products.csv': ('dim_product',
                     ['product_key', 'listing_id', 'product_group_key',
                      'product_name', 'brand', 'description', 'image_url',
                      'product_url', 'category_key', 'is_active']),
    'product_listings.csv': ('product_listing',
                             ['listing_key', 'product_key', 'retailer_key',
                              'source_item_id', 'sku', 'product_url', 'image_url',
                              'first_seen_at', 'last_seen_at', 'is_active']),
    'product_listing_snapshots.csv': ('fact_product_listing',
                                      ['listing_observation_key', 'listing_key',
                                       'date_key', 'crawl_batch_key', 'observed_at',
                                       'price', 'original_price', 'discount_percent',
                                       'currency', 'condition', 'stock_quantity',
                                       'is_pre_order', 'buying_options',
                                       'price_status', 'stock_status',
                                       'data_quality_key', 'is_current']),
    'product_specifications.csv': ('fact_product_specification',
                                   ['product_spec_key', 'product_key', 'attribute_key',
                                    'spec_name', 'normalized_value', 'raw_value',
                                    'spec_unit', 'value_type', 'source',
                                    'confidence_score']),
    'product_ratings.csv': ('fact_product_rating',
                            ['rating_key', 'product_key', 'date_key', 'retailer_key',
                             'rating_value', 'normalized_rating', 'review_count',
                             'rating_numeric_status', 'rating_scale_status',
                             'rating_presence']),
}


def _cell(value):
    if value is None:
        return ''
    if isinstance(value, list):
        return json.dumps(value, ensure_ascii=False)
    return str(value)


def _write_csv(path: Path, rows, fields):
    with path.open('w', encoding='utf-8', newline='') as handle:
        writer = csv.writer(handle)
        writer.writerow(fields)
        for row in rows:
            writer.writerow([_cell(row.get(field)) for field in fields])


def build(input_path: Path, out_dir: Path):
    if out_dir.exists():
        raise SystemExit(f'refusing to overwrite existing {out_dir} (delete it first)')
    payload = json.loads(input_path.read_text(encoding='utf-8'))
    for frame in CSV_PLAN:
        if frame.split('.')[0] not in payload:
            raise SystemExit(f'frame missing from dump: {frame}')
    out_dir.mkdir(parents=True)
    counts = {}
    for filename, (frame, fields) in CSV_PLAN.items():
        rows = payload.get(frame, [])
        _write_csv(out_dir / filename, rows, fields)
        counts[filename] = len(rows)
    manifest = {
        'version': FRAME_VERSION,
        'input_path': str(input_path),
        'input_sha256': hashlib.sha256(input_path.read_bytes()).hexdigest(),
        'gold_snapshot_id': payload.get('gold_snapshot_id'),
        'source_snapshot_id': payload.get('source_snapshot_id'),
        'observed_at_timezone': payload.get('observed_at_timezone', 'UTC'),
        'source_policy_hash': payload.get('source_policy_hash'),
        'gold_policy_hash': payload.get('gold_policy_hash'),
        'counts': counts,
        'out_of_scope': ['product_embeddings', 'recommendations', 'webui_events'],
    }
    (out_dir / 'manifest.json').write_text(json.dumps(manifest, indent=2, ensure_ascii=False) + '\n',
                                           encoding='utf-8')
    print(json.dumps(counts, ensure_ascii=False))
    print(f'frames written to {out_dir}')
    return manifest


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--input', type=Path, required=True,
                        help='path to gold_frames.json from the Gold Spark run')
    parser.add_argument('--out', type=Path, required=True)
    args = parser.parse_args()
    build(args.input.resolve(), args.out.resolve())
