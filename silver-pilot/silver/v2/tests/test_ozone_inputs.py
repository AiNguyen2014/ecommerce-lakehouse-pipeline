"""Mock-S3 contracts for the Ozone Bronze reader. No real endpoint is touched."""
import hashlib
import io
import json
import sys
import tempfile
import unittest
import zipfile
from contextlib import contextmanager
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
from v2 import core, ozone_inputs


class FakeS3:
    """In-memory object store shaped like the boto3 S3 client surface used."""

    def __init__(self, objects, metadata=None):
        self.objects = objects  # {key: bytes}
        self.metadata = metadata or {}
        self.calls = []

    def _obj(self, key):
        if key not in self.objects:
            raise KeyError(key)
        return self.objects[key]

    def head_object(self, Bucket, Key):
        self.calls.append(('head', Key))
        body = self._obj(Key)
        return {'ContentLength': len(body), 'ETag': '"%s"' % hashlib.md5(body).hexdigest(),
                'Metadata': self.metadata.get(Key, {})}

    def get_object(self, Bucket, Key):
        self.calls.append(('get', Key))
        return {'Body': io.BytesIO(self._obj(Key))}

    def get_paginator(self, name):
        assert name == 'list_objects_v2', name
        objects = self.objects

        class _Paginator:
            def paginate(self, Bucket, Prefix, Delimiter=''):
                keys = sorted(k for k in objects if k.startswith(Prefix))
                yield {'Contents': [{'Key': k} for k in keys]}
        return _Paginator()

    def put_object(self, **kwargs):
        self.calls.append(('put', kwargs.get('Key')))
        raise Exception('FakeS3: put not supported in tests')


def unit(source='asus', category='laptop', date='2026-11-01', batch='b1',
         content=b'{"product_url":"u"}\n'):
    digest = hashlib.sha256(content).hexdigest()
    prefix = 'source=%s/ingest_date=%s/batch_id=%s/category=%s' % (source, date, batch, category)
    manifest = {'schema_version': 2, 'source': source, 'category': category,
                'ingest_date': date, 'batch_id': batch,
                'file': {'name': 'products.jsonl', 'remote_key': prefix + '/products.jsonl',
                         'size_bytes': len(content), 'sha256': digest},
                'crawler': {'run_id': 'r1', 'manifest_path': 'm', 'completed_at_utc': 't'},
                'transfer': {'dag_id': 'lakehouse_transfer_batch', 'run_id': 'x', 'attempt': 1,
                             'transferred_at_utc': 'now'}}
    return {
        prefix + '/products.jsonl': content,
        prefix + '/transfer_manifest.json': json.dumps(manifest).encode(),
        prefix + '/_SUCCESS': b'',
    }


class OzoneReaderContracts(unittest.TestCase):
    def test_batch_controller_is_deterministic_and_metadata_only(self):
        units = [{'path': 'a', 'bytes': 3}, {'path': 'b', 'bytes': 5},
                 {'path': 'c', 'bytes': 7}]
        batches = list(ozone_inputs.iter_batches(units, 2))
        self.assertEqual([b['batch_id'] for b in batches],
                         ['silver-00001', 'silver-00002'])
        self.assertEqual([b['unit_count'] for b in batches], [2, 1])
        self.assertEqual([b['expected_bytes'] for b in batches], [8, 7])
        self.assertEqual([u['path'] for b in batches for u in b['units']],
                         ['a', 'b', 'c'])
        with self.assertRaises(ValueError):
            list(ozone_inputs.iter_batches(units, 0))

    def test_discovery_and_snapshot_match(self):
        content = b'{"product_url":"u"}\n'
        digest = hashlib.sha256(content).hexdigest()
        objects = unit(content=content)
        store = ozone_inputs.OzoneStore(FakeS3(objects),'lakehouse-bronze')
        config = {'units': [{'source': 'asus', 'category': 'laptop'}],
                  'snapshot': [{'source': 'asus', 'category': 'laptop', 'ingest_date': '2026-11-01',
                                'batch_id': 'b1', 'sha256': digest, 'file_id': 'f-1',
                                'schema_version': 2, 'eligibility': 'verified_local'}],
                  'limits': {'total_bytes': 1 << 20, 'observations': 1000, 'line_bytes': 1 << 20}}
        found, skipped = ozone_inputs.discover_units(config, store)
        self.assertEqual(skipped, [])
        self.assertEqual(len(found), 1)
        self.assertEqual(found[0]['file_id'], 'f-1')
        self.assertTrue(found[0]['ozone_verified_local_match'])
        selected, coverage = ozone_inputs.select_units(config, found)
        self.assertEqual(coverage['ozone_units_with_snapshot_match'], 1)
        # No snapshot match => still discoverable, but no guarded mapping may fire.
        config['snapshot'] = []
        found2, _ = ozone_inputs.discover_units(config, store)
        self.assertIsNone(found2[0]['file_id'])
        self.assertFalse(found2[0]['ozone_verified_local_match'])

    def test_marker_or_manifest_failure_is_isolated_skip(self):
        objects = unit()
        objects.pop('source=asus/ingest_date=2026-11-01/batch_id=b1/category=laptop/_SUCCESS')
        store = ozone_inputs.OzoneStore(FakeS3(objects),'lakehouse-bronze')
        config = {'units': [{'source': 'asus', 'category': 'laptop'}], 'snapshot': [],
                  'limits': {}}
        found, skipped = ozone_inputs.discover_units(config, store)
        self.assertEqual(found, [])
        self.assertEqual(skipped[0]['reason'], 'commit_marker_missing')
        broken = unit()
        manifest = json.loads(broken['source=asus/ingest_date=2026-11-01/batch_id=b1/category=laptop/transfer_manifest.json'])
        manifest['source'] = 'impersonated'
        broken['source=asus/ingest_date=2026-11-01/batch_id=b1/category=laptop/transfer_manifest.json'] = json.dumps(manifest).encode()
        found, skipped = ozone_inputs.discover_units(config, ozone_inputs.OzoneStore(FakeS3(broken),'lakehouse-bronze'))
        self.assertEqual(found, [])
        self.assertTrue(any('manifest_mismatch' in s['reason'] for s in skipped))

    def test_staging_verifies_pinned_bytes(self):
        content = b'{"a":1}\n{"b":2}\n'
        digest = hashlib.sha256(content).hexdigest()
        objects = unit(content=content)
        store = ozone_inputs.OzoneStore(FakeS3(objects),'lakehouse-bronze')
        config = {'units': [{'source': 'asus', 'category': 'laptop'}], 'snapshot': [],
                  'limits': {'observations': 10, 'total_bytes': 1 << 20, 'line_bytes': 1 << 20}}
        found, _ = ozone_inputs.discover_units(config, store)
        selected, _ = ozone_inputs.select_units(config, found)
        with tempfile_dir() as root:
            custody = ozone_inputs.stage_files(selected, store, root, config)
            self.assertEqual(custody[0]['sha256'], digest)
            self.assertEqual(selected[0]['statistics'],
                             {'physical_lines': 2, 'product_records': 2})
            self.assertTrue((root / found[0]['path']).is_file())

    def test_reader_streams_staged_observations(self):
        content = b'{"product_url":"u"}\n'
        objects = unit(content=content)
        store = ozone_inputs.OzoneStore(FakeS3(objects),'lakehouse-bronze')
        config = {'units': [{'source': 'asus', 'category': 'laptop'}], 'snapshot': [],
                  'limits': {'observations': 10, 'total_bytes': 1 << 20, 'line_bytes': 1 << 20}}
        found, _ = ozone_inputs.discover_units(config, store)
        selected, _ = ozone_inputs.select_units(config, found)
        with tempfile_dir() as root:
            ozone_inputs.stage_files(selected, store, root, config)
            obs = list(ozone_inputs.file_observations(selected[0], root, config))
            self.assertEqual(len(obs), 1)
            # The minimal line lacks the canonical 22 fields, so the worker
            # quarantines it; the reader still surfaces it with evidence intact.
            self.assertFalse(obs[0]['valid'])
            self.assertIn('field_mismatch', ' '.join(obs[0]['issues']))
            self.assertIsNone(obs[0]['file_id'])

    def test_stage_line_count_survives_unicode_line_separators(self):
        # Regression: crawled JSONL can carry raw U+2028 (line separator)
        # bytes inside a record. str.splitlines() treats U+2028 (and \r/\f/\v)
        # as a line break, but the reader's bytes.readline() splits on \n only,
        # so a splitlines-based pin over-counts and trips
        # input:changed_or_count_mismatch_abort. Both pins must therefore equal
        # the reader's \n-only line count.
        content = (b'{"product_url":"u1"}\n'
                   b'{"product_url":"u2 \xe2\x80\xa8 desc"}\n')  # U+2028 in line 2
        objects = unit(content=content)
        store = ozone_inputs.OzoneStore(FakeS3(objects), 'lakehouse-bronze')
        config = {'units': [{'source': 'asus', 'category': 'laptop'}], 'snapshot': [],
                  'limits': {'observations': 10, 'total_bytes': 1 << 20, 'line_bytes': 1 << 20}}
        found, _ = ozone_inputs.discover_units(config, store)
        selected, _ = ozone_inputs.select_units(config, found)
        with tempfile_dir() as root:
            ozone_inputs.stage_files(selected, store, root, config)
            # \n-only count is 2; str.splitlines() of the same bytes would be 3.
            self.assertEqual(selected[0]['statistics'],
                             {'physical_lines': 2, 'product_records': 2})
            obs = list(ozone_inputs.file_observations(selected[0], root, config))
            self.assertEqual(len(obs), 2)

    def test_worker_zip_includes_normalizer_framework(self):
        # core.py imports normalizers.common.value_parser on every executor.
        from v2 import package_snapshot
        root = Path(__file__).resolve().parents[4]
        with tempfile.TemporaryDirectory() as tmp:
            out = Path(tmp) / 'worker_check.zip'
            package_snapshot.package(root, out, code_only=True)
            with zipfile.ZipFile(out) as z:
                nested = zipfile.ZipFile(io.BytesIO(z.read('silver-pilot/silver/v2/v2_worker.zip')))
                inner = nested.namelist()
        self.assertIn('normalizers/common/value_parser.py', inner)
        self.assertIn('normalizers/__init__.py', inner)

    def test_crawler_category_stranger_known_is_discovered_without_file_id(self):
        # A category absent from the profiled units allowlist but present in
        # crawler_categories is accepted (stranger-known) with file_id None
        # and crawler_controls carried through; not in either map => skipped.
        content = b'{"product_url":"u"}\n'
        objects = unit(content=content)
        manifest_key = 'source=asus/ingest_date=2026-11-01/batch_id=b1/category=laptop/transfer_manifest.json'
        manifest = json.loads(objects[manifest_key])
        manifest['crawler_controls'] = {'mode': 'full', 'crawl_scope': 'bounded',
                                        'max_pages': 1, 'max_products': 30,
                                        'min_records': 1, 'delisting_enabled': False}
        objects[manifest_key] = json.dumps(manifest).encode()
        store = ozone_inputs.OzoneStore(FakeS3(objects), 'lakehouse-bronze')
        limits = {'total_bytes': 1 << 20, 'observations': 1000, 'line_bytes': 1 << 20}
        # stranger-unknown: asus/laptop is in neither map. A configured sibling
        # category is required so source=asus/ is listed at all (an all-empty
        # allowlist lists no source and therefore discovers nothing, as before).
        config = {'units': [{'source': 'asus', 'category': 'other_category'}],
                  'snapshot': [], 'limits': limits}
        found, skipped = ozone_inputs.discover_units(config, store)
        self.assertEqual(found, [])
        self.assertEqual(skipped[0]['reason'], 'unit_not_configured')
        # stranger-known: in crawler_categories, not in units
        config['crawler_categories'] = {'asus/laptop': {'max_pages': 1}}
        found, skipped = ozone_inputs.discover_units(config, store)
        self.assertEqual(skipped, [])
        self.assertEqual(len(found), 1)
        self.assertIsNone(found[0]['file_id'])
        self.assertFalse(found[0]['ozone_verified_local_match'])
        self.assertEqual(found[0]['crawler_controls']['mode'], 'full')
        selected, coverage = ozone_inputs.select_units(config, found)
        self.assertEqual(coverage['ozone_units_with_snapshot_match'], 0)
        self.assertEqual(coverage['ozone_units_snapshot_only'], 1)

    def test_commit_guard_detects_drift(self):
        content = b'{"x":1}\n'
        objects = unit(content=content)
        store = ozone_inputs.OzoneStore(FakeS3(objects),'lakehouse-bronze')
        config = {'units': [{'source': 'asus', 'category': 'laptop'}], 'snapshot': [],
                  'limits': {'observations': 10, 'total_bytes': 1 << 20, 'line_bytes': 1 << 20}}
        found, _ = ozone_inputs.discover_units(config, store)
        ozone_inputs.commit_guard(store, found)  # unchanged => pass
        tampered = dict(objects)
        manifest_key = 'source=asus/ingest_date=2026-11-01/batch_id=b1/category=laptop/transfer_manifest.json'
        manifest = json.loads(tampered[manifest_key])
        manifest['file']['sha256'] = 'f' * 64
        tampered[manifest_key] = json.dumps(manifest).encode()
        store2 = ozone_inputs.OzoneStore(FakeS3(tampered),'lakehouse-bronze')
        with self.assertRaises(ozone_inputs.OzoneInputError):
            ozone_inputs.commit_guard(store2, found)


@contextmanager
def tempfile_dir():
    t = tempfile.TemporaryDirectory()
    try:
        yield Path(t.name)
    finally:
        t.cleanup()


if __name__ == '__main__':
    unittest.main()
