"""Offline change-detection and commit/recovery contract for the laptop pilot."""
import sys
import json
import tempfile
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT.parent))

from src.incremental_state import identity, listing_fingerprint, detail_reason, record_fingerprint
from src.incremental_state import Ledger, verify_files, file_digest
from common.writer import StreamingWriter, SCHEMA_FIELDS


class ChangeDetectionTests(unittest.TestCase):
    def test_legacy_csv_checksum_remains_required_when_declared(self):
        with tempfile.TemporaryDirectory() as temporary:
            directory = Path(temporary)
            (directory / 'products_laptop.json').write_text('{}\n')
            csv_path = directory / 'products_laptop.csv'
            csv_path.write_text('legacy CSV')
            (directory / '_SUCCESS_laptop').touch()
            manifest = {'json_sha256': file_digest(directory / 'products_laptop.json'),
                        'csv_sha256': file_digest(csv_path)}
            (directory / '_INCREMENTAL_laptop.json').write_text(json.dumps(manifest))
            verify_files(directory, manifest)
            csv_path.unlink()
            with self.assertRaises(ValueError):
                verify_files(directory, manifest)

    def setUp(self):
        self.product = {'product_id': '62492', 'product_url': 'https://www.phucanh.vn/laptop.html',
                        'name': 'HP Victus', 'price': 26990000, 'original_price': 34500000}
        self.previous = {'listing_fingerprint': listing_fingerprint(self.product),
                         'detail_at': 1000}

    def test_new_changed_and_unchanged_controls(self):
        self.assertEqual(detail_reason(self.product, None, 1100, 3600), 'new')
        self.assertIsNone(detail_reason(self.product, self.previous, 1100, 3600))
        changed = self.product | {'price': 28490000}
        self.assertEqual(detail_reason(changed, self.previous, 1100, 3600), 'changed')

    def test_refresh_finds_detail_only_changes_at_ttl_boundary(self):
        self.assertIsNone(detail_reason(self.product, self.previous, 4599, 3600))
        self.assertEqual(detail_reason(self.product, self.previous, 4600, 3600), 'refresh')
        record = {'price': 26990000, 'specifications': {'RAM': '16 GB'}, 'crawler_at': 'A'}
        self.assertNotEqual(record_fingerprint(record),
                            record_fingerprint(record | {'specifications': {'RAM': '32 GB'}}))
        self.assertEqual(record_fingerprint(record), record_fingerprint(record | {'crawler_at': 'B'}))

    def test_listing_missing_enrichment_does_not_trigger_detail(self):
        richer = self.product | {'sku': 'LAP.HP', 'brand': 'HP', 'rating': 5,
                                'crawler_at': 'ignored', 'description': 'detail only'}
        self.assertEqual(listing_fingerprint(self.product), listing_fingerprint(richer))

    def test_id_keeps_url_alias_but_variant_and_fallback_do_not_collide(self):
        alias = self.product | {'product_url': 'https://www.phucanh.vn/new-laptop.html'}
        self.assertEqual(identity(self.product), identity(alias))
        self.assertEqual(detail_reason(alias, self.previous, 1100, 3600), 'changed')
        self.assertNotEqual(identity(self.product), identity(self.product | {'product_id': '62493'}))
        self.assertNotEqual(identity(self.product), identity(self.product | {'product_id': None}))


class LedgerSafetyTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.output = self.root / 'out'
        self.ledger = Ledger(self.root / 'state.sqlite3', self.output)
        self.addCleanup(self.ledger.close)
        self.product = {'product_id': '62492', 'product_url': 'https://www.phucanh.vn/hp.html',
                        'name': 'HP', 'price': 26990000}
        self.record = dict.fromkeys(SCHEMA_FIELDS)
        self.record.update(source='phucanh', category='laptop', item_id='62492', price=26990000)

    def prepare(self, name='one', *, emit=True):
        output = self.output / name
        self.ledger.begin(output, {'max_products': 1}, 1000)
        self.ledger.stage(output, self.product, self.record, 1000)
        writer = StreamingWriter(output, 'laptop').__enter__()
        self.addCleanup(writer.close)
        if emit:
            writer.append(self.record)
        writer.flush()
        self.ledger.prepare(output, writer, {'detail_requests': 1})
        return output, writer

    def test_commit_requires_marker_and_updates_once(self):
        output, writer = self.prepare()
        self.assertIsNone(self.ledger.get(self.product))
        with self.assertRaises(ValueError):
            self.ledger.commit(output)
        writer.finalize()
        self.ledger.commit(output)
        self.assertEqual(self.ledger.get(self.product)['product']['price'], 26990000)
        generation = self.ledger.generation()
        self.ledger.commit(output)
        self.assertEqual(self.ledger.generation(), generation)
        self.assertTrue(self.ledger.begin(output, {'max_products': 1}, 2000)['replay'])

    def test_recover_crash_after_marker_and_reject_corrupt_outputs(self):
        output, writer = self.prepare()
        writer.finalize()
        self.assertIsNone(self.ledger.get(self.product))
        self.ledger.recover()
        self.assertIsNotNone(self.ledger.get(self.product))
        writer.json_path.write_text('{}\n', encoding='utf-8')
        with self.assertRaises(ValueError):
            self.ledger.begin(output, {'max_products': 1}, 2000)

    def test_before_marker_retry_and_changed_contract(self):
        output, _ = self.prepare()
        self.ledger.recover()
        self.assertIsNone(self.ledger.get(self.product))
        with self.assertRaises(ValueError):
            self.ledger.begin(output, {'max_products': 2}, 2000)
        run = self.ledger.begin(output, {'max_products': 1}, 2000)
        self.assertFalse(run['replay'])
        self.assertEqual(run['observed_at'], 1000)

    def test_empty_delta_is_valid_and_old_unfinished_run_cannot_regress_state(self):
        old, _ = self.prepare('old')
        output, writer = self.prepare('new', emit=False)
        writer.finalize()
        self.ledger.commit(output)
        self.assertEqual(writer.count, 0)
        self.assertIsNotNone(self.ledger.get(self.product))
        with self.assertRaises(ValueError):
            self.ledger.begin(old, {'max_products': 1}, 2000)

    def test_unowned_marker_or_outside_output_root_rejected(self):
        outside = self.root / 'outside'
        with self.assertRaises(ValueError):
            self.ledger.begin(outside, {}, 1000)
        output = self.output / 'foreign'
        output.mkdir(parents=True)
        (output / '_SUCCESS_laptop').touch()
        with self.assertRaises(ValueError):
            self.ledger.begin(output, {}, 1000)


if __name__ == '__main__':
    unittest.main()
