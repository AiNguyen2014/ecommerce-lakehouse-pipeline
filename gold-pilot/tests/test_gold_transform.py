"""Pure Gold transformation contract tests; no Spark or Supabase required."""
import json
import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from gold.v2 import gold_transform

CONFIG = json.loads((Path(__file__).parents[2] / 'silver-pilot/silver/v2/config/silver_v2.json').read_text(encoding='utf-8'))


def row(oid='O1', listing='L1', day='2026-11-11', **overrides):
    product = {
        'source': 'asus', 'marketplace': 'VN', 'category': 'laptops', 'item_id': 'item-1',
        'brand': 'Asus', 'sku': 'sku-1', 'product_name': 'Asus VivoBook M7200',
        'original_price': 100, 'discount_percent': 10, 'price': 90, 'currency': 'VND',
        'condition': 'New', 'stock_quantity': 2, 'specifications': {
            'attributes': {}, 'unmapped': {'/specifications': json.dumps({'RAM': '16 GB'})}},
        'description': 'desc', 'rating': 4, 'review_count': 3, 'is_pre_order': False,
        'buying_options': [], 'image_url': 'https://example/image',
        'product_url': 'https://example/product/1', 'crawler_at': day + 'T10:00:00',
    }
    product.update(overrides)
    return {'record_type': 'OBSERVATION', 'record_key': oid, 'policy_hash': 's' * 64,
            'payload_hash': 'p' * 64, 'identity_status': 'VERIFIED', 'event_type': 'FIRST_SEEN',
            'observation_id': oid, 'listing_id': listing, 'valid': True, 'is_current': True,
            'product': product, 'batch_id': 'b1'}


class Transform(unittest.TestCase):
    def test_builds_all_webui_frames_and_preserves_rating_dq(self):
        frames = gold_transform.transform([row()], CONFIG, source_snapshot_id=7,
                                          source_policy_hash='s' * 64)
        for name in ('dim_date', 'dim_category', 'dim_retailer', 'dim_product_group',
                     'dim_product', 'product_listing', 'fact_product_listing',
                     'fact_product_specification', 'fact_product_rating'):
            self.assertIn(name, frames)
        rating = frames['fact_product_rating'][0]
        self.assertIsNone(rating['normalized_rating'])
        self.assertEqual(rating['rating_scale_status'], 'UNVERIFIED')
        self.assertEqual(frames['fact_product_specification'][0]['raw_value'], '16 GB')

    def test_invalid_and_non_observation_rows_are_rejected(self):
        with self.assertRaisesRegex(ValueError, 'invalid_or_quarantine'):
            gold_transform.transform([{**row(), 'valid': False}], CONFIG,
                                     source_snapshot_id=1, source_policy_hash='s' * 64)
        with self.assertRaisesRegex(ValueError, 'non_observation'):
            gold_transform.transform([{**row(), 'record_type': 'LEDGER'}], CONFIG,
                                     source_snapshot_id=1, source_policy_hash='s' * 64)

    def test_same_listing_multiple_days_has_one_snapshot_per_day(self):
        # Multi-day history: the older day's observation is superseded
        # (is_current=False at the observation level); only the latest day is
        # current. The global fail-closed guard rejects >1 *current*
        # observation, so a valid history carries a single current row.
        first = {**row('O1', day='2026-11-10'), 'is_current': False}
        second = row('O2', day='2026-11-11', price=80)
        frames = gold_transform.transform([first, second], CONFIG, source_snapshot_id=1,
                                          source_policy_hash='s' * 64)
        facts = frames['fact_product_listing']
        self.assertEqual(len(facts), 2)
        self.assertEqual(sum(f['is_current'] for f in facts), 1)

    def test_unknown_category_is_explicit(self):
        frames = gold_transform.transform([row(category='not_in_taxonomy')], CONFIG,
                                          source_snapshot_id=1, source_policy_hash='s' * 64)
        unknown = [r for r in frames['dim_category'] if r['category_code'] == 'not_in_taxonomy']
        self.assertEqual(len(unknown), 1)
        self.assertEqual(unknown[0]['category_status'], 'UNKNOWN')


if __name__ == '__main__':
    unittest.main()
