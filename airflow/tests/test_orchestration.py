"""Offline contracts for Airflow's crawler boundary; no website calls."""
import csv
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import time
import unittest
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / 'dags'))
from crawler_orchestration import (
    Settings, build_plan, child_environment, command_for, run_job, stream_process, validate_output,
)

CRAWLERS = Path(os.getenv('LAKEHOUSE_CRAWLERS_ROOT',
                        str(Path(__file__).resolve().parents[2] / 'crawlers')))


class OrchestrationTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.settings = Settings(self.root / 'crawlers', self.root / 'processed', sys.executable)
        self.cwd = self.settings.crawler_root / 'hoanghamobile'
        self.cwd.mkdir(parents=True)
        common = self.settings.crawler_root / 'common'
        common.mkdir()
        shutil.copyfile(CRAWLERS / 'common/writer.py', common / 'writer.py')
        self.inventory = {'hoanghamobile': {
            'laptop': {'enabled': True, 'schedule_tier': 'daily', 'priority': 10},
            'disabled': {'enabled': False, 'schedule_tier': 'weekly', 'priority': 10},
        }}
        self.params = {'units': [{'source': 'hoanghamobile', 'category': 'laptop'}],
                       'max_pages': 1, 'max_products': 5, 'memory_mb': 512,
                       'min_free_disk_gb': 2, 'request_timeout': 20,
                       'request_retries': 1, 'delay_ms': 1500, 'min_records': 1}

    def plan(self, **params):
        return build_plan(self.settings, self.inventory, self.params | params,
                          'manual__pilot', '2026-10-12T02:00:00+00:00')[0]

    def complete(self, job, *, rows=1):
        sys.path.insert(0, str(CRAWLERS))
        from common.writer import SCHEMA_FIELDS, StreamingWriter
        record = dict.fromkeys(SCHEMA_FIELDS)
        record.update(source='hoanghamobile', category='laptop', product_url='https://example.test/product')
        with StreamingWriter(Path(job['output_dir']), job['category']) as writer:
            for _ in range(rows):
                writer.append(record)
            writer.finalize()

    def fake_success(self, job):
        def execute(*args, **kwargs):
            self.complete(job)
            return {'source': job['source'], 'category': job['category'],
                    'status': 'success', 'records_emitted': 1, 'peak_rss_mb': 40}
        return execute

    def test_plan_is_stable_and_default_pilot_is_bounded(self):
        a, b = self.plan(), self.plan()
        self.assertEqual(a, b)
        self.assertEqual(a['batch_id'], '20261012T020000Z')
        self.assertEqual(a['max_pages'], 1)
        self.assertEqual(a['max_products'], 5)
        self.assertEqual(Path(a['output_dir']).name, 'batch=20261012T020000Z')

    def test_catalog_plan_has_no_page_or_product_limit_and_longer_deadline(self):
        job = self.plan(crawl_scope='catalog', unit_timeout_minutes=180)
        self.assertIsNone(job['max_pages'])
        self.assertEqual(job['max_products'], 0)
        self.assertEqual(job['unit_timeout_seconds'], 10800)
        command = command_for(self.settings, job)
        self.assertIn('--until-end', command)
        self.assertNotIn('--max-pages', command)
        self.assertNotIn('--max-products', command)
        with self.assertRaises(ValueError):
            self.plan(crawl_scope='catalog', mode='incremental')

    def test_central_storage_is_passed_to_cli_and_claims(self):
        from dataclasses import replace
        settings = replace(self.settings, data_root=self.root / 'data')
        job = self.plan()
        command = command_for(settings, job)
        self.assertEqual(command[command.index('--data-root') + 1], str(settings.data_root))
        with patch('crawler_orchestration.stream_process', side_effect=self.fake_success(job)):
            run_job(settings, job)
        self.assertTrue((settings.data_root / 'state/orchestration/hoanghamobile' / job['batch_id'] / 'laptop.json').is_file())
        self.assertFalse((self.cwd / '.runtime').exists())

    def test_rejects_disabled_unknown_duplicate_and_path_injection(self):
        for units in [[{'source': 'hoanghamobile', 'category': 'disabled'}],
                      [{'source': '../escape', 'category': 'laptop'}],
                      [{'source': 'hoanghamobile', 'category': '../laptop'}],
                      self.params['units'] * 2]:
            with self.subTest(units=units), self.assertRaises(ValueError):
                self.plan(units=units)

    def test_rejects_unbounded_or_invalid_pilot_controls(self):
        for change in [{'max_pages': 0}, {'max_products': 0}, {'memory_mb': True},
                       {'request_retries': 4}, {'min_free_disk_gb': float('nan')},
                       {'units': []}, {'min_records': 6}]:
            with self.subTest(change=change), self.assertRaises(ValueError):
                self.plan(**change)

    def test_phongvu_page_limit_and_source_specific_flags(self):
        inventory = {'phongvu': {'laptop': {'enabled': True, 'priority': 10}}}
        params = self.params | {'units': [{'source': 'phongvu', 'category': 'laptop'}]}
        with self.assertRaises(ValueError):
            build_plan(self.settings, inventory, params | {'max_pages': 2}, 'run', '2026-10-12T02:00:00Z')
        job = build_plan(self.settings, inventory, params, 'run', '2026-10-12T02:00:00Z')[0]
        command = command_for(self.settings, job)
        self.assertNotIn('--max-products', command)
        self.assertNotIn('--delay-ms', command)
        self.assertIn('--batch-id', command)
        self.assertNotIn('--run-id', command)

    def test_all_source_commands_pass_actual_cli_dry_run(self):
        settings = Settings(CRAWLERS, self.root / 'processed', sys.executable)
        for source, category in [('cellphones', 'laptop'), ('fptshop', 'laptops'),
                                 ('phongvu', 'laptop'), ('hoanghamobile', 'laptop'),
                                 ('phucanh', 'laptop'), ('thuancomputer', 'laptop'),
                                 ('ebay', 'ebay_us__computer__laptop')]:
            inventory = {source: {category: {'enabled': True, 'priority': 10}}}
            params = self.params | {'units': [{'source': source, 'category': category}]}
            job = build_plan(settings, inventory, params, 'pilot', '2026-10-12T02:00:00Z')[0]
            result = subprocess.run(command_for(settings, job) + ['--dry-run'],
                                    cwd=settings.crawler_root / source, capture_output=True,
                                    text=True, timeout=15)
            self.assertEqual(result.returncode, 0, (source, result.stderr))
            self.assertEqual(json.loads(result.stdout)['category'], category)

    def test_retry_finalized_batch_never_launches_crawler_again(self):
        job = self.plan()
        with patch('crawler_orchestration.stream_process', side_effect=self.fake_success(job)) as process:
            result = run_job(self.settings, job)
            output = Path(job['output_dir']) / 'products_laptop.json'
            before = output.read_bytes()
            again = run_job(self.settings, job)
        self.assertEqual(process.call_count, 1)
        self.assertEqual(result['records'], 1)
        self.assertTrue(again['reused'])
        self.assertEqual(output.read_bytes(), before)

    def test_same_timestamp_different_run_or_options_is_collision(self):
        job = self.plan()
        with patch('crawler_orchestration.stream_process', side_effect=self.fake_success(job)):
            run_job(self.settings, job)
        for other in [job | {'run_id': 'another-run'}, self.plan(max_products=4)]:
            with self.subTest(other=other), self.assertRaises(ValueError):
                run_job(self.settings, other)

    def test_unowned_finalized_batch_is_never_adopted(self):
        job = self.plan()
        self.complete(job)
        with self.assertRaises(ValueError), patch('crawler_orchestration.stream_process') as process:
            run_job(self.settings, job)
        process.assert_not_called()

    def test_missing_marker_or_corrupt_output_is_failure(self):
        job = self.plan()
        self.complete(job)
        (Path(job['output_dir']) / '_SUCCESS_laptop').unlink()
        with self.assertRaises(ValueError):
            validate_output(job)
        (Path(job['output_dir']) / '_SUCCESS_laptop').touch()
        (Path(job['output_dir']) / 'products_laptop.json').write_text('{}\n', encoding='utf-8')
        with self.assertRaises(ValueError):
            validate_output(job)

    def test_csv_content_must_match_jsonl(self):
        job = self.plan()
        self.complete(job)
        path = Path(job['output_dir']) / 'products_laptop.csv'
        # A present historical CSV must still agree with JSONL.
        from common.writer import SCHEMA_FIELDS
        with path.open('w', encoding='utf-8-sig', newline='') as handle:
            writer = csv.DictWriter(handle, fieldnames=SCHEMA_FIELDS)
            writer.writeheader()
            record = json.loads((path.parent / 'products_laptop.json').read_text(encoding='utf-8'))
            record['source'] = 'other'
            writer.writerow(record)
        with self.assertRaises(ValueError):
            validate_output(job)

    def test_duplicate_products_are_rejected(self):
        job = self.plan()
        self.complete(job, rows=2)
        with self.assertRaisesRegex(ValueError, 'Duplicate'):
            validate_output(job)

    def test_catalog_preserves_distinct_skus_sharing_a_url_but_rejects_duplicate_identity(self):
        sys.path.insert(0,str(CRAWLERS))
        from common.writer import SCHEMA_FIELDS,StreamingWriter
        for skus in [('red','blue'),('red','red')]:
            job=self.plan(crawl_scope='catalog') | {'output_dir':str(self.root / ('rows-'+'-'.join(skus)))}
            with StreamingWriter(job['output_dir'],'laptop') as writer:
                for sku in skus:
                    row=dict.fromkeys(SCHEMA_FIELDS)
                    row.update(source=job['source'],category='laptop',item_id=456,sku=sku,
                               product_url='https://example.test/shared-parent')
                    writer.append(row)
                writer.finalize()
            proof=dict(source=job['source'],category='laptop',batch_id=job['batch_id'],coverage_complete=True,
                       records=2,pages=1,termination='api_declared_total',delisting_enabled=False)
            (Path(job['output_dir'])/'_CATALOG_laptop.json').write_text(json.dumps(proof))
            if skus[0]==skus[1]:
                with self.assertRaisesRegex(ValueError,'Duplicate'):
                    validate_output(job)
            else:
                self.assertEqual(validate_output(job)['records'],2)

    def test_catalog_proof_accepts_all_known_termination_tokens(self):
        """Guard against the fptshop incident: 'api_price_partitions' was emitted
        by the fptshop catalog walker but missing from the validator allowlist,
        so valid fptshop catalog runs were rejected at validate_output.
        """
        sys.path.insert(0, str(CRAWLERS))
        from common.writer import SCHEMA_FIELDS, StreamingWriter
        terminations = ('api_empty_page', 'api_declared_total', 'html_no_next_link',
                       'grouped_api_total', 'grouped_api_empty_page', 'api_price_partitions')
        for token in terminations:
            with self.subTest(termination=token):
                job = self.plan(crawl_scope='catalog') | {'output_dir': str(self.root / f'term-{token}')}
                with StreamingWriter(job['output_dir'], 'laptop') as writer:
                    row = dict.fromkeys(SCHEMA_FIELDS)
                    row.update(source=job['source'], category='laptop', item_id=456, sku=token,
                               product_url='https://example.test/shared-parent')
                    writer.append(row)
                    writer.finalize()
                proof = dict(source=job['source'], category='laptop', batch_id=job['batch_id'],
                             coverage_complete=True, records=1, pages=1, termination=token,
                             delisting_enabled=False)
                (Path(job['output_dir']) / '_CATALOG_laptop.json').write_text(json.dumps(proof))
                self.assertEqual(validate_output(job)['records'], 1)

    def test_retry_partial_attempt_rebuilds_without_appending(self):
        job = self.plan()
        def interrupted(*args, **kwargs):
            root = Path(job['output_dir'])
            root.mkdir(parents=True)
            (root / '_inprogress_products_laptop.json').write_text('partial', encoding='utf-8')
            raise RuntimeError('interrupted')
        with patch('crawler_orchestration.stream_process', side_effect=interrupted):
            with self.assertRaises(RuntimeError):
                run_job(self.settings, job)
        with patch('crawler_orchestration.stream_process', side_effect=self.fake_success(job)):
            self.assertEqual(run_job(self.settings, job)['records'], 1)
        self.assertEqual((Path(job['output_dir']) / '_inprogress_products_laptop.json').read_text(), 'partial')

    def test_child_does_not_receive_airflow_auth_or_database_secrets(self):
        with patch.dict(os.environ, {'AIRFLOW__CORE__FERNET_KEY': 'test-fernet',
                                     'POSTGRES_PASSWORD': 'test-db', 'EBAY_ACCESS_TOKEN': 'source-token'}):
            environment = child_environment()
        self.assertNotIn('AIRFLOW__CORE__FERNET_KEY', environment)
        self.assertNotIn('POSTGRES_PASSWORD', environment)
        self.assertEqual(environment['EBAY_ACCESS_TOKEN'], 'source-token')

    def test_streamed_logs_redact_source_credentials(self):
        code = 'import os; print(os.environ["EBAY_ACCESS_TOKEN"]); print(\'{"status":"success"}\')'
        with patch.dict(os.environ, {'EBAY_ACCESS_TOKEN': 'secret-fixture-token'}):
            with self.assertLogs('crawler_orchestration', level='INFO') as captured:
                stream_process([sys.executable, '-c', code], self.root, timeout=5)
        self.assertNotIn('secret-fixture-token', '\n'.join(captured.output))
        self.assertIn('[REDACTED]', '\n'.join(captured.output))

    def test_zero_rows_follow_writer_contract_but_fail_pilot_minimum(self):
        job = self.plan()
        self.complete(job, rows=0)
        with self.assertRaises(ValueError):
            validate_output(job)
        self.assertEqual(validate_output(job | {'min_records': 0})['records'], 0)

    def test_nonzero_exit_and_missing_summary_are_not_success(self):
        with self.assertRaises(RuntimeError):
            stream_process([sys.executable, '-c', 'raise SystemExit(1)'], self.root, timeout=5)
        with self.assertRaises(RuntimeError):
            stream_process([sys.executable, '-c', 'print("not summary")'], self.root, timeout=5)

    def test_silent_process_timeout_is_bounded(self):
        with self.assertRaises(TimeoutError):
            stream_process([sys.executable, '-c', 'import time; time.sleep(60)'],
                           self.root, timeout=0.2)

    @unittest.skipUnless(os.name == 'posix', 'Process-group cleanup is a Linux runtime contract')
    def test_timeout_terminates_descendants(self):
        import psutil
        pid_file = self.root / 'child.pid'
        code = ('import subprocess,sys,time; from pathlib import Path; '
                'p=subprocess.Popen([sys.executable,"-c","import time; time.sleep(60)"]); '
                'Path(sys.argv[1]).write_text(str(p.pid)); time.sleep(60)')
        with self.assertRaises(TimeoutError):
            stream_process([sys.executable, '-c', code, str(pid_file)], self.root, timeout=1)
        pid = int(pid_file.read_text())
        for _ in range(20):
            if not psutil.pid_exists(pid) or psutil.Process(pid).status() == psutil.STATUS_ZOMBIE:
                break
            time.sleep(0.05)
        else:
            self.fail('Child process survived crawler timeout')

    @unittest.skipUnless(os.name == 'posix', 'Airflow SIGTERM cleanup is a Linux runtime contract')
    def test_task_cancellation_terminates_crawler(self):
        import psutil
        pid_file = self.root / 'crawler.pid'
        helper_dir = str(Path(__file__).resolve().parents[1] / 'dags')
        code = ('import sys; sys.path.insert(0,sys.argv[1]); '
                'from crawler_orchestration import stream_process; '
                'stream_process([sys.executable,"-c",'
                '"import os,sys,time; from pathlib import Path; Path(sys.argv[1]).write_text(str(os.getpid())); time.sleep(60)",'
                'sys.argv[2]],sys.argv[3],timeout=60)')
        runner = subprocess.Popen([sys.executable, '-B', '-c', code, helper_dir,
                                   str(pid_file), str(self.root)], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        self.addCleanup(lambda: runner.kill() if runner.poll() is None else None)
        deadline = time.monotonic() + 5
        while not pid_file.exists() and time.monotonic() < deadline:
            time.sleep(0.05)
        self.assertTrue(pid_file.exists())
        child_pid = int(pid_file.read_text())
        self.addCleanup(lambda: psutil.Process(child_pid).kill() if psutil.pid_exists(child_pid) else None)
        runner.terminate()
        runner.wait(timeout=5)
        for _ in range(20):
            if not psutil.pid_exists(child_pid) or psutil.Process(child_pid).status() == psutil.STATUS_ZOMBIE:
                break
            time.sleep(0.05)
        else:
            self.fail('Crawler survived Airflow task SIGTERM')


if __name__ == '__main__':
    unittest.main()
