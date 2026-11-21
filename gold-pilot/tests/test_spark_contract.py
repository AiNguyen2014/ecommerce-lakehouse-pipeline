"""Gold Spark-layer contracts testable on the host (no Spark JVM)."""
import json
import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from gold.v2 import gold_spark, gold_transform


class NamespaceGate(unittest.TestCase):
    def test_gold_namespace_patterns(self):
        self.assertEqual(gold_spark.validate_namespace('c', 'gold_v1_test'),
                         'c.gold_v1_test.publication_v1')
        self.assertEqual(gold_spark.validate_namespace('c', 'gold_v1_prod_20261111'),
                         'c.gold_v1_prod_20261111.publication_v1')

    def test_foreign_or_test_silver_namespaces_rejected(self):
        for ns in ('silver_v2_test', 'gold_prod', 'c.gold'):
            with self.assertRaises(ValueError, msg=ns):
                gold_spark.validate_namespace('c', ns)

    def test_source_must_be_production_silver(self):
        self.assertEqual(gold_spark.silver_table('silver_v2_local', 'silver_v2_prod_rc1'),
                         'silver_v2_local.silver_v2_prod_rc1.publication_v2')
        with self.assertRaises(ValueError):
            gold_spark.silver_table('silver_v2_local', 'silver_v2_test')
        with self.assertRaises(ValueError):
            gold_spark.silver_table('silver_v2_local', 'silver_v2_prod', 'other')


class CatalogSessionAndLockContract(unittest.TestCase):
    def test_s3_warehouse_uses_s3catalog_and_s3fileio(self):
        import os
        os.environ['OZONE_S3_ENDPOINT'] = 'http://192.168.194.138:9878'
        os.environ['AWS_ACCESS_KEY_ID'] = 'AK'
        os.environ['AWS_SECRET_ACCESS_KEY'] = 'SK'
        try:
            configs = dict(gold_spark._catalog_session_configs('gold_v1_local', 's3a://lakehouse-gold'))
            self.assertEqual(configs['spark.sql.catalog.gold_v1_local'],
                             'org.apache.iceberg.spark.SparkCatalog')
            self.assertEqual(configs['spark.sql.catalog.gold_v1_local.type'], 'hadoop')
            self.assertEqual(configs['spark.sql.catalog.gold_v1_local.io-impl'],
                             'org.apache.iceberg.aws.s3.S3FileIO')
            self.assertEqual(configs['spark.sql.catalog.gold_v1_local.s3.endpoint'],
                             'http://192.168.194.138:9878')
            self.assertEqual(configs['spark.sql.catalog.gold_v1_local.s3.path-style-access'], 'true')
        finally:
            os.environ.pop('OZONE_S3_ENDPOINT', None)
            os.environ.pop('AWS_ACCESS_KEY_ID', None)
            os.environ.pop('AWS_SECRET_ACCESS_KEY', None)

    def test_file_warehouse_uses_hadoop_catalog(self):
        configs = dict(gold_spark._catalog_session_configs('c', 'file:///opt/warehouse'))
        self.assertEqual(configs['spark.sql.catalog.c'], 'org.apache.iceberg.spark.SparkCatalog')
        self.assertEqual(configs['spark.sql.catalog.c.type'], 'hadoop')

    def test_s3_warehouse_requires_credentials(self):
        import os
        os.environ.pop('AWS_ACCESS_KEY_ID', None)
        os.environ.pop('AWS_SECRET_ACCESS_KEY', None)
        with self.assertRaises(RuntimeError):
            gold_spark._catalog_session_configs('c', 's3a://lakehouse-gold')

    def test_s3_writer_lock_fails_closed_without_client(self):
        with self.assertRaises(ValueError):
            with gold_spark.writer_lock('s3a://lakehouse-gold'):
                pass

    def test_s3_lock_key_is_scoped_per_table(self):
        self.assertEqual(gold_spark._s3_lock_key('gold_v1_local.gold_v1_prod.publication_v1'),
                         'gold-v1/gold_v1_local.gold_v1_prod.publication.lock')

    def test_unsupported_warehouse_scheme_rejected(self):
        with self.assertRaises(ValueError):
            gold_spark._catalog_session_configs('c', 'hdfs:///ns/table')


class SerializeContract(unittest.TestCase):
    def test_row_keys_and_payloads_are_deterministic(self):
        frames = gold_transform.transform([{'record_type': 'OBSERVATION', 'observation_id': 'O1',
                                           'listing_id': 'L1', 'valid': True, 'batch_id': 'b1',
                                           'product': {'source': 'asus', 'marketplace': 'VN',
                                                      'category': 'laptops', 'product_name': 'X M1',
                                                      'brand': 'Asus', 'price': 1, 'crawler_at': '2026-11-11T00:00:00',
                                                      'product_url': 'https://example/p'}}],
                                          {'taxonomy': {'main_categories': [
                                              {'id': 'computers', 'display_name': 'Computers',
                                               'subcategories': [{'id': 'laptops'}]}]}},
                                          source_snapshot_id=3, source_policy_hash='p')
        rows1 = gold_spark._serialize_rows(frames, 3, 'p', 'g')
        same_record = {'record_type': 'OBSERVATION', 'observation_id': 'O1',
                       'listing_id': 'L1', 'valid': True, 'batch_id': 'b1',
                       'product': {'source': 'asus', 'marketplace': 'VN', 'category': 'laptops',
                                   'product_name': 'X M1', 'brand': 'Asus', 'price': 1,
                                   'crawler_at': '2026-11-11T00:00:00',
                                   'product_url': 'https://example/p'}}
        same_frames = gold_transform.transform([same_record],
                                               {'taxonomy': {'main_categories': [
                                                   {'id': 'computers', 'display_name': 'Computers',
                                                    'subcategories': [{'id': 'laptops'}]}]}},
                                               source_snapshot_id=3, source_policy_hash='p')
        rows2 = gold_spark._serialize_rows(same_frames, 3, 'p', 'g')
        self.assertEqual(rows1, rows2)
        for row in rows1:
            self.assertEqual(len(row['payload_hash']), 64)
            self.assertLessEqual(row['source_snapshot_id'], 3)

    def test_policy_hash_binds_source_lineage(self):
        import tempfile
        with tempfile.TemporaryDirectory() as tmp:
            cfg = Path(tmp) / 'gold_v1.json'
            cfg.write_text('{"version":"1.0.0"}', encoding='utf-8')
            h1 = gold_spark.policy_hash(cfg, 'p1', 1)
            h2 = gold_spark.policy_hash(cfg, 'p1', 2)
            self.assertNotEqual(h1, h2)
            self.assertEqual(h1, gold_spark.policy_hash(cfg, 'p1', 1))


if __name__ == '__main__':
    unittest.main()
