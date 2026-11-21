"""Gold-only Supabase loader: load the nine WebUI catalog tables, never the AI tables.

Compared with the legacy loader (``load_to_supabase.py``), this one is
intentionally narrower and safer:

- It only ever TRUNCATEs (RESTRICT) and INSERTs the nine catalog tables, in a
  hard allowlist. If the allowlist or the column plan is ever edited to reach
  ``product_embeddings``, ``recommendations`` or ``webui_events`` the module
  refuses to start, so a bad edit cannot silently wipe AI/WebUI data.
- Surrogate keys are explicit TEXT(64) SHA-256 values coming from the Gold
  export; no database identity is ever relied on.
- Truncate runs child -> parent with RESTRICT so an FK is never violated and no
  downstream AI row is ever swept away by the loader.

Connection: Supabase transaction pooler (port 6543) via --url or SUPABASE_DB_URL.

Usage:
    python TLCN/load_gold_to_supabase.py --url "postgresql://user:pass@host:6543/postgres"
    SUPABASE_DB_URL=... python TLCN/load_gold_to_supabase.py --truncate-webui
"""
from __future__ import annotations

import argparse
import csv
import json
import os
import sys
from pathlib import Path

from dotenv import load_dotenv

load_dotenv(Path(__file__).resolve().with_name('.env'))

DEFAULT_OUT = Path(__file__).resolve().parent / 'outputs' / 'gold_frames_v1'
PAGE_SIZE = 5000

# The exact set this loader may write. Anything else (including the three AI
# tables) is out of scope and guarded against below.
WEBUI_TABLES = ['retailers', 'categories', 'dim_date', 'product_groups',
                'products', 'product_listings', 'product_listing_snapshots',
                'product_specifications', 'product_ratings']
LOAD_ORDER = ['dim_date', 'categories', 'retailers', 'product_groups',
              'products', 'product_listings', 'product_listing_snapshots',
              'product_specifications', 'product_ratings']
TRUNCATE_ORDER = list(reversed(LOAD_ORDER))

PROTECTED = {'product_embeddings', 'recommendations', 'webui_events'}

PLAN_COLUMNS = {
    'dim_date': ['date_key', 'date_yyyymmdd', 'full_date', 'year', 'quarter',
                 'month', 'week_of_year', 'day_of_month', 'day_name', 'is_weekend'],
    'categories': ['category_key', 'parent_category_key', 'category_code',
                   'category_name', 'category_status', 'category_level', 'category_path'],
    'retailers': ['retailer_key', 'marketplace', 'retailer_name', 'is_active'],
    'product_groups': ['product_group_key', 'brand', 'model_number', 'category_code',
                       'identity_status', 'match_method', 'match_confidence',
                       'canonicalization_version'],
    'products': ['product_key', 'listing_id', 'product_group_key', 'product_name',
                 'brand', 'description', 'image_url', 'product_url', 'category_key',
                 'is_active'],
    'product_listings': ['listing_key', 'product_key', 'retailer_key', 'source_item_id',
                         'sku', 'product_url', 'image_url', 'first_seen_at',
                         'last_seen_at', 'is_active'],
    'product_listing_snapshots': ['listing_observation_key', 'listing_key', 'date_key',
                                  'crawl_batch_key', 'observed_at', 'price',
                                  'original_price', 'discount_percent', 'currency',
                                  'condition', 'stock_quantity', 'is_pre_order',
                                  'buying_options', 'price_status', 'stock_status',
                                  'is_current'],
    'product_specifications': ['product_spec_key', 'product_key', 'attribute_key',
                               'spec_name', 'normalized_value', 'raw_value', 'spec_unit',
                               'value_type', 'source', 'confidence_score'],
    'product_ratings': ['rating_key', 'product_key', 'date_key', 'retailer_key',
                        'rating_value', 'normalized_rating', 'review_count',
                        'rating_numeric_status', 'rating_scale_status', 'rating_presence'],
}


def _guard_allowlist():
    for table in LOAD_ORDER + TRUNCATE_ORDER:
        if table not in WEBUI_TABLES:
            raise SystemExit(f'safety: loader table {table!r} left the WebUI allowlist')
    if PROTECTED & set(LOAD_ORDER):
        raise SystemExit('safety: loader would touch a protected AI table')


def get_driver():
    try:
        import psycopg2, psycopg2.extras
        return psycopg2, psycopg2.extras
    except ImportError:
        try:
            import psycopg, psycopg.extras
            return psycopg, psycopg.extras
        except ImportError:
            sys.exit('No Postgres driver. Install one:\n'
                     '    pip install psycopg2-binary\n'
                     '(or: pip install "psycopg[binary]")')


def _cell(value):
    if value in ('', None):
        return None
    return value


def load_table(extras, conn, table, csv_path):
    cols = PLAN_COLUMNS[table]
    sql = f'INSERT INTO public.{table} ({", ".join(cols)}) VALUES %s'
    cur = conn.cursor()
    total, batch = 0, []

    def push(rows):
        nonlocal total
        extras.execute_values(cur, sql, rows, page_size=PAGE_SIZE)
        conn.commit()
        total += len(rows)

    with csv_path.open(encoding='utf-8', newline='') as handle:
        for d in csv.DictReader(handle):
            if table == 'product_specifications':
                # Confidence is deliberately left to the generated default/NULL.
                d['confidence_score'] = None
            batch.append([_cell(d.get(c)) for c in cols])
            if len(batch) >= PAGE_SIZE:
                push(batch); batch = []
    if batch:
        push(batch)
    return total


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--url', default=None)
    parser.add_argument('--out', type=Path, default=DEFAULT_OUT)
    parser.add_argument('--truncate-webui', action='store_true',
                        help='RESTRICT-truncate the nine WebUI tables in child->parent order')
    parser.add_argument('--no-refresh-view', action='store_true')
    args = parser.parse_args()

    _guard_allowlist()
    url = args.url or os.environ.get('SUPABASE_DB_URL') or os.environ.get('SUPABASE_DB_URI')
    if not url:
        sys.exit('No connection string. Pass --url "postgresql://..." or set SUPABASE_DB_URL.')
    psycopg, extras = get_driver()
    conn = psycopg.connect(url)
    conn.autocommit = True

    if args.truncate_webui:
        for table in TRUNCATE_ORDER:
            conn.cursor().execute(f'TRUNCATE public.{table} RESTRICT')
            print('truncated', table, '(RESTRICT)')

    counts = {}
    for table in LOAD_ORDER:
        path = args.out / ('%s.csv' % table)
        if not path.exists():
            sys.exit(f'missing frame file: {path}')
        counts[table] = load_table(extras, conn, table, path)
        print('loaded %-28s %9d rows' % (table, counts[table]))

    if not args.no_refresh_view:
        cur = conn.cursor()
        try:
            cur.execute('REFRESH MATERIALIZED VIEW public.product_catalog_current')
            print('refreshed materialized view product_catalog_current')
        except Exception as exc:
            print('skipped view refresh: %s' % exc, file=sys.stderr)

    print('\ntotal:', json.dumps(counts, ensure_ascii=False))
    conn.close()


if __name__ == '__main__':
    main()
