"""Daily defaults, installed DAG dependencies and every selected CLI dry-run."""
from pathlib import Path
from copy import deepcopy
import subprocess
import sys
import tempfile
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / 'dags'))
from lakehouse_crawler import dag
from crawler_orchestration import Settings, discover, build_plan, command_for
from crawler_batch import VIETNAM_SOURCES, daily_units


class DailyDagTests(unittest.TestCase):
    def test_units_is_optional_in_trigger_form_and_still_validates_subsets(self):
        from airflow.exceptions import ParamValidationError
        param=deepcopy(dag.params.get_param('units'))
        self.assertIn('null',param.schema['type'])
        self.assertEqual(param.resolve(value=[]),[])
        self.assertIsNone(param.resolve(value=None))
        subset=[{'source':'phongvu','category':'laptop'}]
        self.assertEqual(param.resolve(value=subset),subset)
        with self.assertRaises(ParamValidationError):
            param.resolve(value=[{'source':'not_a_vietnamese_supplier','category':'laptop'}])

    def test_all_enabled_defaults_and_leaf_cannot_mask_failed_crawler(self):
        params = dag.params.dump()
        self.assertEqual(params['units'], [])
        self.assertEqual(params['mode'], 'full')
        self.assertEqual(params['crawl_scope'], 'catalog')
        self.assertEqual(params['listing_transport'], 'http')
        self.assertEqual(params['max_products'], 30)
        self.assertTrue(params['enable_scheduled'])
        self.assertFalse(dag.catchup)
        self.assertEqual(dag.max_active_tasks, 1)
        self.assertEqual(dag.get_task('publish_batch').trigger_rule, 'all_done')
        leaf = dag.get_task('validate_ingest')
        self.assertEqual(leaf.trigger_rule, 'all_success')
        self.assertEqual(leaf.upstream_task_ids, {'crawl_unit', 'publish_batch'})

    def test_all_current_vietnam_categories_accept_http_daily_commands(self):
        settings = Settings.from_env()
        inventory = discover(settings, sources=VIETNAM_SOURCES)
        units = daily_units(inventory)
        self.assertEqual({x['source'] for x in units}, set(VIETNAM_SOURCES))
        self.assertEqual(len(units), sum(x.get('enabled') is True for s in VIETNAM_SOURCES for x in inventory[s].values()))
        with tempfile.TemporaryDirectory() as temporary:
            settings = Settings(settings.crawler_root, Path(temporary), sys.executable)
            params = dag.params.dump() | {'units': units}
            jobs = build_plan(settings, inventory, params, 'offline__daily', '2026-10-13T12:00:00Z')
            for job in jobs:
                result = subprocess.run(command_for(settings, job) + ['--dry-run'], cwd=settings.crawler_root / job['source'],
                                        capture_output=True, text=True, timeout=30)
                self.assertEqual(result.returncode, 0, (job['source'], job['category'], result.stderr))

    def test_http_multi_page_plan_is_rejected_before_execution(self):
        settings = Settings.from_env()
        for source, category in [('cellphones', 'laptop'), ('fptshop', 'laptops')]:
            with self.subTest(source=source), self.assertRaises(ValueError):
                build_plan(settings, {source: {category: {'enabled': True}}}, dag.params.dump() |
                           {'units': [{'source': source, 'category': category}], 'max_pages': 2, 'crawl_scope':'bounded'},
                           'offline', '2026-10-13T12:00:00Z')
