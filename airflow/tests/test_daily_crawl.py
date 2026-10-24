"""Daily scope, isolated failures and Spark input contract; no website calls."""
import json
import csv
import hashlib
import os
from pathlib import Path
import shutil
import sys
import tempfile
import unittest
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / 'dags'))
from crawler_orchestration import Settings, build_plan
from crawler_batch import daily_units, initialize_batch, execute_unit, finalize_batch, read_ingest_manifest

CRAWLERS = Path(os.getenv('LAKEHOUSE_CRAWLERS_ROOT', str(Path(__file__).resolve().parents[2] / 'crawlers')))


class DailyCrawlTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.settings = Settings(self.root / 'crawlers', self.root / 'processed', sys.executable)
        target = self.settings.crawler_root / 'common/writer.py'
        target.parent.mkdir(parents=True)
        shutil.copyfile(CRAWLERS / 'common/writer.py', target)
        self.inventory = {'hoanghamobile': {'laptop': {'enabled': True}},
                          'phucanh': {'laptop': {'enabled': True}, 'off': {'enabled': False}},
                          'ebay': {'sandbox': {'enabled': True}}}
        self.jobs = build_plan(self.settings, self.inventory, {'units': daily_units(self.inventory), 'max_products': 30},
                               'manual__daily_test', '2026-10-13T12:00:00Z')

    def produce(self, settings, job):
        sys.path.insert(0, str(CRAWLERS))
        from common.writer import StreamingWriter, SCHEMA_FIELDS
        record = dict.fromkeys(SCHEMA_FIELDS)
        record.update(source=job['source'], category=job['category'], product_url='https://example.test/item',
                      crawler_at='2026-10-13T12:00:01Z')
        with StreamingWriter(job['output_dir'], job['category']) as writer:
            writer.append(record)
            writer.finalize()
        return {'records': 1, 'summary': {'status': 'success', 'mode': 'full', 'pages': 1}}

    def execute(self, job):
        with patch('crawler_batch.preflight', return_value=[job]), patch('crawler_batch.run_job', side_effect=self.produce):
            return execute_unit(self.settings, job)

    def test_daily_selection_all_enabled_vietnam_only(self):
        units = daily_units(self.inventory)
        self.assertEqual({x['source'] for x in units}, {'hoanghamobile', 'phucanh'})
        self.assertEqual(len(units), 2)
        with self.assertRaises(ValueError): daily_units({'ebay': self.inventory['ebay']})

    def test_catalog_requires_terminal_proof_and_publishes_version_two(self):
        self.jobs = build_plan(self.settings, self.inventory,
            {'units':daily_units(self.inventory), 'crawl_scope':'catalog'},
            'manual__catalog', '2026-10-16T05:00:00Z')
        initialize_batch(self.settings, self.jobs)
        for job in self.jobs:
            self.produce(self.settings, job)
            with self.assertRaises(ValueError):
                from crawler_orchestration import validate_output
                validate_output(job)
            proof = dict(source=job['source'], category=job['category'], batch_id=job['batch_id'],
                         coverage_complete=True, records=1, pages=1, termination='html_no_next_link',
                         delisting_enabled=False)
            (Path(job['output_dir']) / f'_CATALOG_{job["category"]}.json').write_text(json.dumps(proof))
            with patch('crawler_batch.preflight'), patch('crawler_batch.run_job', return_value={'records':1}):
                execute_unit(self.settings,job)
        result = finalize_batch(self.settings, self.jobs)
        manifest = read_ingest_manifest(result['manifest'], self.settings.output_root)
        self.assertEqual(manifest['schema_version'],2)
        self.assertTrue(manifest['coverage_complete'])
        self.assertTrue(all(x['output_kind']=='catalog_snapshot' for x in manifest['units']))
        proof_path = next(Path(self.jobs[0]['output_dir']).glob('_CATALOG_*.json'))
        proof_path.write_text('{}')
        with self.assertRaises(ValueError):
            read_ingest_manifest(result['manifest'], self.settings.output_root)

    def test_complete_manifest_relative_paths_hashes_schema_and_replay(self):
        initialize_batch(self.settings, self.jobs)
        for job in self.jobs: self.execute(job)
        result = finalize_batch(self.settings, self.jobs)
        original = Path(result['manifest']).read_bytes()
        manifest = read_ingest_manifest(result['manifest'], self.settings.output_root)
        self.assertEqual(len(manifest['units']), 2)
        self.assertEqual(manifest['schema_version'], 1)
        self.assertFalse(manifest['coverage_complete'])
        self.assertTrue(all(not Path(x['jsonl']['path']).is_absolute() for x in manifest['units']))
        self.assertEqual(finalize_batch(self.settings, self.jobs)['manifest'], result['manifest'])
        self.assertEqual(Path(result['manifest']).read_bytes(), original)
        data = self.settings.output_root / manifest['units'][0]['jsonl']['path']
        data.write_text('tampered')
        with self.assertRaises(ValueError): read_ingest_manifest(result['manifest'], self.settings.output_root)

    def test_failed_or_missing_unit_writes_report_without_ready_manifest(self):
        initialize_batch(self.settings, self.jobs)
        self.execute(self.jobs[0])
        with patch('crawler_batch.preflight', side_effect=ValueError('unavailable')):
            with self.assertRaises(ValueError): execute_unit(self.settings, self.jobs[1])
        with self.assertRaises(RuntimeError): finalize_batch(self.settings, self.jobs)
        reports = list(self.settings.output_root.glob('_manifests/**/report.json'))
        self.assertEqual(len(reports), 1)
        report = json.loads(reports[0].read_text())
        self.assertEqual(report['successful_units'], 1)
        self.assertEqual(report['failed_units'], 1)
        self.assertFalse((reports[0].parent / 'manifest.json').exists())

    def test_marker_without_success_status_never_publishes_and_collision_fails(self):
        initialize_batch(self.settings, self.jobs)
        for job in self.jobs: self.produce(self.settings, job)
        with self.assertRaises(RuntimeError): finalize_batch(self.settings, self.jobs)
        with self.assertRaises(ValueError): initialize_batch(self.settings, [j | {'run_id': 'other'} for j in self.jobs])

    def test_old_unit_manifests_remain_finalizable_without_stat_extensions(self):
        initialize_batch(self.settings, self.jobs)
        for job in self.jobs:
            self.execute(job)
        for path in self.settings.output_root.glob('_manifests/**/units/*.json'):
            payload = json.loads(path.read_text())
            payload.pop('completed_at_utc', None)
            for entry in payload['units']:
                for kind in ('jsonl', 'csv'):
                    if kind in entry:
                        entry[kind].pop('mtime_ns', None)
            path.write_text(json.dumps(payload))
        self.assertEqual(finalize_batch(self.settings, self.jobs)['units'], len(self.jobs))

    def test_json_only_manifest_and_legacy_csv_manifest_both_validate(self):
        initialize_batch(self.settings, self.jobs)
        for job in self.jobs:
            self.execute(job)
        path = next(self.settings.output_root.glob('_manifests/**/units/*.json'))
        payload = json.loads(path.read_text())
        entry = payload['units'][0]
        self.assertNotIn('csv', entry)
        self.assertFalse(list(self.settings.output_root.rglob('*.csv')))
        # Recreate a historical paired unit without changing production output.
        json_path = self.settings.output_root / entry['jsonl']['path']
        record = json.loads(json_path.read_text(encoding='utf-8'))
        csv_path = json_path.with_suffix('.csv')
        with csv_path.open('w', encoding='utf-8-sig', newline='') as handle:
            writer = csv.DictWriter(handle, fieldnames=list(record))
            writer.writeheader()
            writer.writerow(record)
        entry['csv'] = {'path': csv_path.relative_to(self.settings.output_root).as_posix(),
                        'bytes': csv_path.stat().st_size,
                        'sha256': hashlib.sha256(csv_path.read_bytes()).hexdigest()}
        path.write_text(json.dumps(payload))
        result = finalize_batch(self.settings, self.jobs)
        self.assertEqual(len(read_ingest_manifest(result['manifest'], self.settings.output_root)['units']), len(self.jobs))
        csv_path.unlink()
        with self.assertRaises(ValueError):
            read_ingest_manifest(result['manifest'], self.settings.output_root)

    def test_consumer_rejects_path_escape_duplicate_units_and_wrong_category(self):
        initialize_batch(self.settings, self.jobs)
        for job in self.jobs: self.execute(job)
        result = finalize_batch(self.settings, self.jobs)
        path = Path(result['manifest']); original = path.read_text()
        for change in ('escape', 'duplicate', 'category', 'batch', 'kind'):
            payload = json.loads(original)
            if change == 'escape': payload['units'][0]['jsonl']['path'] = '../outside.json'
            if change == 'duplicate': payload['units'].append(payload['units'][0])
            if change == 'category': payload['units'][0]['category'] = 'other'
            if change == 'batch': payload['units'][0]['batch_id'] = '20261014T120000Z'
            if change == 'kind': payload['units'][0]['output_kind'] = 'incremental_delta'
            path.write_text(json.dumps(payload))
            with self.assertRaises(ValueError): read_ingest_manifest(path, self.settings.output_root)
