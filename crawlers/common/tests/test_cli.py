import json
import subprocess
import sys
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
INVENTORY = json.loads(Path(__file__).with_name('category_inventory.json').read_text(encoding='utf-8'))


class CLIContractTests(unittest.TestCase):
    def test_catalog_cli_is_unlimited_and_rejects_conflicting_page_caps(self):
        result=self.command('phongvu','--category','laptop','--until-end','--dry-run')
        self.assertEqual(result.returncode,0,result.stderr)
        self.assertEqual(json.loads(result.stdout)['output_kind'],'catalog_snapshot')
        self.assertIsNone(json.loads(result.stdout)['end_page'])
        for cap in ('--max-pages=1','--end-page=2'):
            result=self.command('phucanh','--category','laptop','--until-end',cap,'--dry-run')
            self.assertNotEqual(result.returncode,0)

    def command(self, source, *args):
        # -S proves discovery/dry-run work without third-party dependencies.
        return subprocess.run([sys.executable, '-S', '-m', 'src.main', *args],
                              cwd=ROOT / source, capture_output=True, text=True, timeout=15)

    def test_inventory_and_dry_run(self):
        for source, expected in INVENTORY.items():
            with self.subTest(source=source):
                result = self.command(source, '--list-categories', '--json')
                self.assertEqual(result.returncode, 0, result.stderr)
                entries = json.loads(result.stdout)
                self.assertEqual({key: value['url'] for key, value in entries.items()}, expected)
                key = next(iter(expected))
                result = self.command(source, '--category', key, '--dry-run', '--batch-id', '20261010T010203Z')
                self.assertEqual(result.returncode, 0, result.stderr)
                plan = json.loads(result.stdout)
                self.assertEqual(plan['category'], key)
                self.assertEqual(plan['ingest_date'], '2026-10-10')
                self.assertTrue(plan['memory_guard_implemented'])

    def test_missing_all_and_future_flags_fail_before_runtime(self):
        for source, expected in INVENTORY.items():
            key = next(iter(expected))
            unsupported_incremental = 'computer_components' if source == 'phucanh' else key
            for args in [[], ['--category', 'all'], ['--category', unsupported_incremental, '--mode', 'incremental'],
                         ['--category', key, '--start-page', '2', '--end-page', '1'],
                         ['--category', key, '--max-memory-mb', '0']]:
                with self.subTest(source=source, args=args):
                    result = self.command(source, *args)
                    self.assertEqual(result.returncode, 1, result.stderr)
                    self.assertNotIn('ModuleNotFoundError', result.stderr)

    def test_cellphones_legacy_and_conflicting_batch(self):
        result = self.command('cellphones', 'laptop', '--dry-run')
        self.assertEqual(result.returncode, 0, result.stderr)
        result = self.command('cellphones', '--category', 'laptop', '--dry-run',
                              '--batch-id', '20261010T010203', '--batch-date', '2026-10-09')
        self.assertEqual(result.returncode, 1)

    def test_retry_limit_applies_to_dry_run(self):
        for source in ['hoanghamobile', 'phucanh', 'thuancomputer']:
            with self.subTest(source=source):
                result = self.command(source, '--category', 'laptop', '--dry-run', '--max-retries', '4')
                self.assertEqual(result.returncode, 1, result.stderr)
                self.assertIn('--max-retries cannot exceed 3', result.stderr)
                self.assertNotIn('ModuleNotFoundError', result.stderr)

    def test_phucanh_incremental_pilot_cli_is_pure_and_scoped(self):
        result = self.command('phucanh', '--category', 'laptop', '--mode', 'incremental',
                              '--dry-run', '--max-pages', '1', '--max-products', '3')
        self.assertEqual(result.returncode, 0, result.stderr)
        plan = json.loads(result.stdout)
        self.assertTrue(plan['incremental_state_implemented'])
        self.assertEqual(plan['output_kind'], 'incremental_delta')
        for arguments in [
            ['--category', 'computer_components', '--mode', 'incremental', '--dry-run'],
            ['--category', 'laptop', '--mode', 'incremental', '--listing-only', '--dry-run'],
            ['--category', 'laptop', '--mode', 'incremental', '--parse-only', '--dry-run'],
            ['--category', 'laptop', '--mode', 'incremental', '--detail-refresh-hours', '0'],
            ['--category', 'laptop', '--state-path', 'unused.sqlite3', '--dry-run'],
        ]:
            with self.subTest(arguments=arguments):
                result = self.command('phucanh', *arguments)
                self.assertEqual(result.returncode, 1, result.stderr)
                self.assertNotIn('ModuleNotFoundError', result.stderr)

    def test_ebay_units_and_legacy_entry(self):
        result = self.command('ebay', '--list-categories', '--json')
        self.assertEqual(result.returncode, 0, result.stderr)
        entries = json.loads(result.stdout)
        self.assertEqual(len(entries), 480)
        self.assertEqual(sum(entry['enabled'] for entry in entries.values()), 160)
        key = 'ebay_us__computer__laptop'
        result = self.command('ebay', '--category', key, '--dry-run', '--max-pages', '1')
        self.assertEqual(result.returncode, 0, result.stderr)
        plan = json.loads(result.stdout)
        self.assertEqual(plan['config']['marketplace'], 'EBAY_US')
        self.assertEqual(plan['config']['api_params'], {'q': 'laptop'})
        legacy = subprocess.run([sys.executable, '-S', 'main.py', '--category', key, '--dry-run'],
                                cwd=ROOT / 'ebay', capture_output=True, text=True, timeout=15)
        self.assertEqual(legacy.returncode, 0, legacy.stderr)
        for args in [[], ['--category', 'all'], ['--category', 'computer'],
                     ['--category', 'ebay_fr__computer__laptop'],
                     ['--category', key, '--mode', 'incremental']]:
            result = self.command('ebay', *args)
            self.assertEqual(result.returncode, 1, result.stderr)
            self.assertNotIn('ModuleNotFoundError', result.stderr)

    def test_tier_filter(self):
        result = self.command('ebay', '--list-categories', '--tier', 'weekly', '--json')
        self.assertEqual(result.returncode, 0, result.stderr)
        entries = json.loads(result.stdout)
        self.assertEqual(len(entries), 320)
        self.assertTrue(all(entry['schedule_tier'] == 'weekly' for entry in entries.values()))

    def test_runtime_selects_only_requested_unit(self):
        probe = Path(__file__).with_name('runtime_probe.py')
        for source in [*INVENTORY, 'ebay']:
            with self.subTest(source=source):
                # Explicit source path because the probe file is outside src/.
                code = "import sys,runpy; sys.path.insert(0,'.'); sys.argv=['probe',sys.argv[1]]; runpy.run_path(" + repr(str(probe)) + ")"
                result = subprocess.run([sys.executable, '-c', code, source],
                                        cwd=ROOT / source, capture_output=True, text=True, timeout=15)
                self.assertEqual(result.returncode, 0, result.stderr)
                calls = json.loads(result.stdout.splitlines()[-1])
                listings = [call for call in calls if call[0] == 'listing']
                if source == 'ebay':
                    self.assertEqual(listings, [['listing', 'EBAY_US', 'laptop', 0],
                                                ['listing', 'EBAY_GB', 'ssd', 0]])
                else:
                    key = 'laptops' if source == 'fptshop' else 'laptop'
                    self.assertEqual(listings, [['listing', key, INVENTORY[source][key]]])

    def test_phucanh_grouped_api_range(self):
        import os
        probe = Path(__file__).with_name('runtime_probe.py')
        code = "import sys,runpy; sys.path.insert(0,'.'); sys.argv=['probe','phucanh']; runpy.run_path(" + repr(str(probe)) + ")"
        result = subprocess.run([sys.executable, '-c', code], cwd=ROOT / 'phucanh',
                                env={**os.environ, 'PROBE_SCENARIO': 'api_range'},
                                capture_output=True, text=True, timeout=15)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(json.loads(result.stdout.splitlines()[-1]), [['api_listing', 2]])


if __name__ == '__main__':
    unittest.main()
