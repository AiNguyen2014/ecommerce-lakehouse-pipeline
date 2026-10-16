"""Fixed-cohort audit, due-time guard and immutable replay without real HTTP."""
from datetime import datetime, timezone
import json
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT.parent))
from src.observation import observe
from src.parser import parse_listing, parse_product_detail
from src.mapper import map_product
from src.incremental_state import NAMESPACE, identity, listing_fingerprint, record_fingerprint


class ObservationTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.listing = (ROOT / 'tests/fixtures/listing.html').read_text(encoding='utf-8')
        self.detail = (ROOT / 'tests/fixtures/detail.html').read_text(encoding='utf-8')
        self.products = []
        self.details = {}
        self.calls = []
        for index in range(3):
            pid = str(62492 + index)
            html = self.listing.replace('62492', pid).replace('laptop-hp-gaming-victus-15-fa2452tx-d44vlpa.html', 'item-' + pid + '.html')
            listing = parse_listing(html, 'laptop')[0]
            detail = self.detail.replace('62492', pid).replace('laptop-hp-gaming-victus-15-fa2452tx-d44vlpa.html', 'item-' + pid + '.html')
            product = parse_product_detail(detail, listing)
            self.details[listing['product_url']] = detail
            self.products.append({'key': identity(listing), 'listing_fingerprint': listing_fingerprint(listing),
                                  'record_fingerprint': record_fingerprint(map_product(product)), 'product': product})
        self.current_listing = self.listing.replace('laptop-hp-gaming-victus-15-fa2452tx-d44vlpa.html', 'item-62492.html')
        self.baseline = {'namespace': NAMESPACE, 'observed_at': 1000, 'items': self.products}
        self.baseline_path = self.root / 'baseline.json'
        self.baseline_path.write_text(json.dumps(self.baseline))

    def fetch(self, url, *args, **kwargs):
        self.calls.append(url)
        if url in self.details:
            return self.details[url]
        return self.current_listing

    def run_sample(self, **kwargs):
        with patch('src.observation.fetch_html', side_effect=self.fetch):
            return observe(self.baseline_path, self.root / 'samples', 24, now=1000 + 86400,
                           min_free_disk_gb=0, **kwargs)

    def test_frozen_ids_missing_listing_is_not_delisting_and_replay_has_no_http(self):
        result = self.run_sample()
        report = json.loads(Path(result['report']).read_text())
        self.assertEqual(len(self.calls), 4)
        self.assertEqual({x['key'] for x in report['items']}, {x['key'] for x in self.products})
        self.assertEqual(sum(not x['listing_observed'] for x in report['items']), 2)
        self.assertFalse(report['delisting_enabled'])
        self.assertFalse(any(x['record_changed'] for x in report['items']))
        self.assertEqual(self.baseline_path.read_text(), json.dumps(self.baseline))
        first = Path(result['report']).read_bytes()
        self.assertEqual(self.run_sample()['http_requests'], 0)
        self.assertEqual(len(self.calls), 4)
        self.assertEqual(Path(result['report']).read_bytes(), first)

    def test_detail_only_specs_change_is_visible_without_listing_signal(self):
        url = self.products[0]['product']['product_url']
        self.details[url] = self.details[url].replace('16Gb DDR5 5200', '32Gb DDR5 5200')
        result = self.run_sample()
        row = json.loads(Path(result['report']).read_text())['items'][0]
        self.assertFalse(row['listing_changed'])
        self.assertTrue(row['record_changed'])
        self.assertIn('specifications', row['changed_fields'])

    def test_early_invalid_namespace_duplicate_or_external_url_never_calls_http(self):
        with self.assertRaises(ValueError):
            with patch('src.observation.fetch_html', side_effect=self.fetch):
                observe(self.baseline_path, self.root / 'samples', 24, now=1001, min_free_disk_gb=0)
        for alter in ('namespace', 'duplicate', 'url'):
            data = json.loads(json.dumps(self.baseline))
            if alter == 'namespace': data['namespace'] = 'wrong'
            if alter == 'duplicate': data['items'][1] = data['items'][0]
            if alter == 'url': data['items'][0]['product']['product_url'] = 'https://example.com/item.html'
            self.baseline_path.write_text(json.dumps(data))
            with self.assertRaises(ValueError): self.run_sample()
        self.assertEqual(self.calls, [])

    def test_challenge_failure_and_tampered_raw_never_become_success(self):
        url = self.products[0]['product']['product_url']
        saved = self.details[url]
        self.details[url] = '<h1>Challenge</h1>'
        with self.assertRaises(ValueError): self.run_sample()
        self.assertFalse((self.root / 'samples/24h/report.json').exists())
        self.details[url] = saved
        result = self.run_sample()
        raw = Path(result['report']).parent / 'listing.html'
        raw.write_text('tampered')
        calls = len(self.calls)
        with self.assertRaises(ValueError): self.run_sample()
        self.assertEqual(len(self.calls), calls)
