"""Incremental opt-in, empty delta and ledger-aware Airflow replay, all offline."""
import json
import os
from pathlib import Path
import shutil
import sys
import tempfile
import unittest
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / 'dags'))
from crawler_orchestration import Settings, build_plan, command_for, run_job, validate_output

CRAWLERS = Path(os.getenv('LAKEHOUSE_CRAWLERS_ROOT', str(Path(__file__).resolve().parents[2] / 'crawlers')))
sys.path.insert(0, str(CRAWLERS / 'phucanh'))
sys.path.insert(0, str(CRAWLERS))
from src.incremental_state import Ledger, run_contract
from common.writer import SCHEMA_FIELDS, StreamingWriter


class IncrementalOrchestrationTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.settings = Settings(self.root / 'crawlers', self.root / 'processed', sys.executable)
        for relative in ('common/writer.py', 'phucanh/src/incremental_state.py'):
            target = self.settings.crawler_root / relative
            target.parent.mkdir(parents=True, exist_ok=True)
            shutil.copyfile(CRAWLERS / relative, target)
        self.inventory = {'phucanh': {'laptop': {'enabled': True, 'priority': 10,
                                              'url': 'https://www.phucanh.vn/may-tinh-xach-tay-laptop.html'}}}
        self.params = {'units': [{'source': 'phucanh', 'category': 'laptop'}],
                       'mode': 'incremental', 'state_profile': 'pilot', 'detail_refresh_hours': 168,
                       'max_pages': 1, 'max_products': 3, 'min_records': 1}

    def job(self, **params):
        return build_plan(self.settings, self.inventory, self.params | params,
                          'manual__incremental', '2026-10-13T10:00:00Z')[0]

    def contract(self, job):
        return run_contract('laptop', job['listing_url'], 1, job['max_pages'],
                            job['max_products'], job['detail_refresh_hours'])

    def publish(self, job, *, rows=0, commit=True):
        directory = Path(job['output_dir'])
        with Ledger(job['state_path'], job['output_root']) as ledger:
            ledger.begin(directory, self.contract(job), 1000)
            product = {'product_id': '1', 'product_url': 'https://www.phucanh.vn/item.html',
                       'category': 'laptop', 'name': 'Laptop', 'price': 100}
            record = dict.fromkeys(SCHEMA_FIELDS)
            record.update(source='phucanh', category='laptop', item_id='1', product_url=product['product_url'])
            ledger.stage(directory, product, record, 1000)
            with StreamingWriter(directory, 'laptop') as writer:
                if rows:
                    writer.append(record)
                writer.flush()
                ledger.prepare(directory, writer, {'http_requests': 1})
                writer.finalize()
            if commit:
                ledger.commit(directory)
        return directory

    def summary(self, job, *, replay=False, rows=0):
        return {'source': 'phucanh', 'category': 'laptop', 'status': 'success',
                'mode': 'incremental', 'output_kind': 'incremental_delta',
                'records_emitted': rows, 'replay': replay, 'metrics': {'http_requests': 0 if replay else 1}}

    def test_incremental_plan_uses_managed_profile_and_cli(self):
        job = self.job()
        self.assertEqual(job['mode'], 'incremental')
        self.assertIn('/incremental/pilot/phucanh', job['output_root'].replace('\\', '/'))
        self.assertIn('--state-path', command_for(self.settings, job))
        self.assertIn('--detail-refresh-hours', command_for(self.settings, job))
        other = self.job(state_profile='other')
        self.assertNotEqual(job['state_path'], other['state_path'])
        self.assertNotEqual(job['output_root'], other['output_root'])

    def test_invalid_mode_profile_and_unsupported_source_rejected(self):
        for change in ({'mode': 'auto'}, {'state_profile': '../escape'}, {'state_profile': ''},
                       {'detail_refresh_hours': 0}, {'detail_refresh_hours': True}):
            with self.subTest(change=change), self.assertRaises(ValueError):
                self.job(**change)
        inventory = {'hoanghamobile': {'laptop': {'enabled': True}}}
        with self.assertRaises(ValueError):
            build_plan(self.settings, inventory, self.params | {'units': [{'source': 'hoanghamobile', 'category': 'laptop'}]},
                       'run', '2026-10-13T10:00:00Z')

    def test_zero_delta_requires_committed_ledger_and_valid_sidecar(self):
        job = self.job()
        directory = self.publish(job, commit=False)
        with self.assertRaises(ValueError):
            validate_output(job, crawler_root=self.settings.crawler_root)
        with Ledger(job['state_path'], job['output_root']) as ledger:
            ledger.recover()
        verified = validate_output(job, crawler_root=self.settings.crawler_root)
        self.assertEqual(verified['records'], 0)
        self.assertEqual(verified['output_kind'], 'incremental_delta')
        (directory / '_INCREMENTAL_laptop.json').unlink()
        with self.assertRaises(ValueError):
            validate_output(job, crawler_root=self.settings.crawler_root)

    def test_replay_runs_cli_to_recover_ledger_but_requires_zero_http(self):
        job = self.job()
        def first(*args, **kwargs):
            self.publish(job, commit=False)
            raise RuntimeError('Process stopped after marker')
        with patch('crawler_orchestration.stream_process', side_effect=first):
            with self.assertRaises(RuntimeError):
                run_job(self.settings, job)
        def replay(*args, **kwargs):
            with Ledger(job['state_path'], job['output_root']) as ledger:
                ledger.recover()
                self.assertTrue(ledger.begin(job['output_dir'], self.contract(job), 2000)['replay'])
            return self.summary(job, replay=True)
        with patch('crawler_orchestration.stream_process', side_effect=replay) as process:
            result = run_job(self.settings, job)
        self.assertTrue(result['reused'])
        self.assertEqual(process.call_count, 1)
        with patch('crawler_orchestration.stream_process', return_value=self.summary(job, replay=True) | {'metrics': {'http_requests': 1}}):
            with self.assertRaises(ValueError):
                run_job(self.settings, job)

    def test_new_delta_and_tampered_output_or_state_profile(self):
        job = self.job()
        def first(*args, **kwargs):
            self.publish(job, rows=1)
            return self.summary(job, rows=1)
        with patch('crawler_orchestration.stream_process', side_effect=first):
            self.assertEqual(run_job(self.settings, job)['records'], 1)
        with self.assertRaises(ValueError):
            validate_output(job | {'state_path': str(self.root / 'missing.sqlite3')}, crawler_root=self.settings.crawler_root)
        (Path(job['output_dir']) / 'products_laptop.json').write_text('', encoding='utf-8')
        with self.assertRaises(ValueError):
            validate_output(job, crawler_root=self.settings.crawler_root)


if __name__ == '__main__':
    unittest.main()
