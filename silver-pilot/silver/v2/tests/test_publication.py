"""Namespace gate and Ozone/S3 writer-lock contracts. No Spark or Ozone is touched."""
import io
import json
import re
import sys
import unittest
import zipfile
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
from v2 import package_snapshot, publication


class FakeS3:
    """Records put/delete calls; mimics S3 conditional-put conflict semantics."""

    def __init__(self, locked=False):
        self.locked = locked
        self.puts, self.deletes, self.bodies = [], [], []

    def put_object(self, Bucket, Key, Body=None, IfNoneMatch=None, **_):
        self.puts.append(Key)
        self.bodies.append(Body)
        if IfNoneMatch != '*':
            raise AssertionError('the writer lock must be a conditional put')
        if self.locked:
            raise publication.OzoneLockConflict('lock held by another publisher')
        self.locked = True

    def delete_object(self, Bucket, Key, **_):
        self.deletes.append(Key)
        self.locked = False


class NamespaceGate(unittest.TestCase):
    def test_test_and_prod_namespaces_accepted(self):
        self.assertEqual(publication.table_name('c', 'silver_v2_test'),
                         'c.silver_v2_test.publication_v2')
        self.assertEqual(publication.table_name('c', 'silver_v2_test_rc1'),
                         'c.silver_v2_test_rc1.publication_v2')
        self.assertEqual(publication.table_name('c', 'silver_v2_prod_rc1'),
                         'c.silver_v2_prod_rc1.publication_v2')

    def test_foreign_namespaces_rejected(self):
        for namespace in ('silver_prod', 'silver_v2', 'prod_silver_v2',
                          'other_v2_test_x', 'silver_v2_test_x.'):
            with self.assertRaises(ValueError, msg=namespace):
                publication.table_name('c', namespace)
        with self.assertRaises(ValueError):
            publication.table_name('9bad', 'silver_v2_test')

    def test_namespace_regex_matches_table_name_gate(self):
        text = Path(publication.__file__).read_text(encoding='utf-8')
        self.assertIn("silver_v2_(?:test|prod)", text)
        self.assertIn("re.fullmatch(r'silver_v2_(?:test|prod)(?:_[A-Za-z0-9_]+)?',namespace)", text)


class S3WriterLock(unittest.TestCase):
    def test_acquires_and_releases_on_success(self):
        client = FakeS3()
        with publication.writer_lock('s3a://lakehouse-iceberg/silver_v2_test',
                                     s3_client=client, lock_key='silver-v2/lock'):
            pass
        self.assertEqual(client.puts, ['silver-v2/lock'])
        self.assertEqual(client.deletes, ['silver-v2/lock'])
        self.assertFalse(client.locked)

    def test_in_use_conflict_keeps_waiting_then_fails_closed(self):
        import os
        os.environ['SILVER_V2_LOCK_WAIT_SECONDS'] = '0'
        try:
            client = FakeS3(locked=True)
            with self.assertRaises(RuntimeError):
                with publication.writer_lock('s3a://lakehouse-iceberg/silver_v2_test',
                                              s3_client=client, lock_key='silver-v2/lock'):
                    pass
        finally:
            os.environ.pop('SILVER_V2_LOCK_WAIT_SECONDS', None)

    def test_uncertain_commit_keeps_the_lock_object(self):
        client = FakeS3()
        with self.assertRaises(RuntimeError):
            with publication.writer_lock('s3a://lakehouse-iceberg/silver_v2_test',
                                        s3_client=client, lock_key='silver-v2/lock'):
                raise RuntimeError('simulated_uncertain_commit')
        self.assertEqual(client.deletes, [])  # never auto-released on failure

    def test_s3_warehouse_requires_client_and_key(self):
        with self.assertRaises(ValueError):
            with publication.writer_lock('s3a://bucket/wh'):
                pass
        client = FakeS3()
        with self.assertRaises(ValueError):
            with publication.writer_lock('s3a://bucket/wh', s3_client=client):
                pass

    def test_unsupported_schemes_rejected(self):
        for warehouse in ('hdfs://cluster/wh', 'gs://bucket/wh', 'abfs://acct/wh'):
            with self.assertRaises(ValueError, msg=warehouse):
                with publication.writer_lock(warehouse, s3_client=FakeS3()):
                    pass

    def test_file_warehouse_lock_file_contract(self):
        import tempfile
        with tempfile.TemporaryDirectory() as tmp:
            warehouse = Path(tmp).as_uri()   # file:///C:/... (Win) or file:///tmp/... (linux)
            with publication.writer_lock(warehouse):
                lock = Path(tmp) / '.atomic-silver-v2-publisher.lock'
                self.assertTrue(lock.exists())
            self.assertFalse(lock.exists())  # released after a clean commit
            # A remote-host file warehouse (non-empty netloc) must be rejected
            # by the local-file guard. Two-slash form parses netloc=<host>;
            # (three-slash file:///x has empty netloc and is a local path).
            with self.assertRaises(ValueError):
                with publication.writer_lock('file://otherhost/x'):
                    pass

    def test_lock_object_metadata_records_owner(self):
        client = FakeS3()
        with publication.writer_lock('s3a://lakehouse-iceberg/silver_v2_test',
                                     s3_client=client, lock_key='lock'):
            pass
        self.assertIn('owner', json.loads(client.bodies[0]))


class WorkerZip(unittest.TestCase):
    def test_worker_zip_bundles_normalizer_framework(self):
        root = Path(__file__).resolve().parents[4]
        import tempfile
        with tempfile.TemporaryDirectory() as tmp:
            out = Path(tmp) / 'bundle.zip'
            package_snapshot.package(root, out, code_only=True)
            with zipfile.ZipFile(out) as z:
                inner = zipfile.ZipFile(io.BytesIO(
                    z.read('silver-pilot/silver/v2/v2_worker.zip'))).namelist()
        for name in ('v2/core.py', 'normalizers/__init__.py',
                     'normalizers/common/__init__.py',
                     'normalizers/common/value_parser.py'):
            self.assertIn(name, inner)
        # No accidental double prefix or stray files.
        self.assertFalse(any(n.startswith('normalizers/normalizers') for n in inner))


if __name__ == '__main__':
    unittest.main()
