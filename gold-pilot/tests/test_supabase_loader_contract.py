"""Static safety tests for the Gold-only Supabase loader."""
import ast
import importlib.util
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
PATH = ROOT / 'TLCN' / 'load_gold_to_supabase.py'
spec = importlib.util.spec_from_file_location('gold_loader', PATH)
loader = importlib.util.module_from_spec(spec)
spec.loader.exec_module(loader)


class LoaderSafety(unittest.TestCase):
    def test_allowlist_excludes_ai_tables(self):
        self.assertEqual(set(loader.LOAD_ORDER), set(loader.WEBUI_TABLES))
        self.assertTrue(loader.PROTECTED.isdisjoint(loader.LOAD_ORDER))
        loader._guard_allowlist()

    def test_no_cascade_in_gold_loader(self):
        source = PATH.read_text(encoding='utf-8').upper()
        self.assertNotIn('CASCADE', source)
        self.assertIn('RESTRICT', source)

    def test_every_load_plan_column_is_in_the_schema_plan(self):
        for table in loader.LOAD_ORDER:
            self.assertTrue(loader.PLAN_COLUMNS[table], table)


if __name__ == '__main__':
    unittest.main()
