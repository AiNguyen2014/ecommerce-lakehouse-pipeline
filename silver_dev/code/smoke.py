"""Actual Spark/Iceberg smoke on synthetic rows; Bronze is hash-checked only."""
import hashlib
import json
import os
import socket
from pathlib import Path
import sys
import threading
import time
import unittest

from pyspark.sql import SparkSession
import pyspark

RUNTIME = Path('/workspace/runtime')
CONFIG = Path('/workspace/config')
REPORT = {}


class SparkIcebergSmoke(unittest.TestCase):
    def test_runtime_and_iceberg(self):
        run_id = os.environ['SILVER_RUN_ID']
        self.assertRegex(run_id, r'^\d{8}T\d{6}Z_[0-9a-f]{8}$')
        # A network-isolated Spark process must still resolve its own hostname.
        self.assertEqual(socket.gethostbyname(socket.gethostname()), '127.0.0.1')
        self.assertEqual(Path('/sys/fs/cgroup/memory.max').read_text().strip(), str(3584 * 1024**2))
        quota, period = map(int, Path('/sys/fs/cgroup/cpu.max').read_text().split())
        self.assertEqual(quota / period, 2)
        expected = json.loads((CONFIG / 'dependencies.lock.json').read_text())['expected_runtime']
        spark = SparkSession.builder.appName('silver-dev-smoke').getOrCreate()
        self.addCleanup(spark.stop)
        actual = {'spark': spark.version, 'pyspark': pyspark.__version__,
                  'python_minor': '.'.join(map(str, sys.version_info[:2])),
                  'python_full': sys.version,
                  'java_major': spark._jvm.java.lang.System.getProperty('java.specification.version'),
                  'java_full': spark._jvm.java.lang.System.getProperty('java.runtime.version'),
                  'scala': spark._jvm.scala.util.Properties.versionNumberString(),
                  'hadoop': spark._jvm.org.apache.hadoop.util.VersionInfo.getVersion(),
                  'iceberg': spark._jvm.org.apache.iceberg.IcebergBuild.version()}
        REPORT['actual_runtime'] = actual
        for key, value in expected.items():
            self.assertEqual(actual[key], value, key)
        self.assertEqual(actual['pyspark'], expected['spark'])
        self.assertEqual(spark.sparkContext.master, 'local[2]')
        self.assertEqual(spark.conf.get('spark.sql.catalog.silver_local.warehouse'),
                         'file:///workspace/runtime/warehouse')
        self.assertEqual(spark.range(10).count(), 10)
        mount_options = {line.split()[1]: line.split()[3].split(',')
                         for line in Path('/proc/mounts').read_text().splitlines()}
        for target in ['/', '/workspace/code', '/workspace/config']:
            self.assertIn('ro', mount_options[target], target)
        verified = []
        for item in json.loads((CONFIG / 'pilot-inputs.json').read_text())['inputs']:
            path = Path(item['container'])
            self.assertIn('ro', mount_options[str(path)])
            digest = hashlib.sha256()
            count = size = 0
            with path.open('rb') as stream:
                for line in stream:
                    digest.update(line)
                    size += len(line)
                    count += 1
            self.assertEqual((digest.hexdigest(), size, count),
                             (item['sha256'], item['bytes'], item['lines']))
            verified.append({'path': str(path), 'lines': count, 'sha256': digest.hexdigest()})
        REPORT['read_only_bronze_checks'] = verified
        namespace = 'smoke_' + run_id.lower()
        table = f'silver_local.{namespace}.probe'
        spark.sql(f'CREATE NAMESPACE silver_local.{namespace}')
        spark.sql(f'CREATE TABLE {table} (id STRING NOT NULL, price DECIMAL(20,4), raw STRING) '
                  "USING iceberg TBLPROPERTIES ('format-version'='2')")
        spark.sql(f'''INSERT INTO {table} VALUES
                  ('001', CAST(0 AS DECIMAL(20,4)), '{{"ram":"8GB + 8GB","unknown":{{"k":1}}}}'),
                  ('2', CAST(NULL AS DECIMAL(20,4)), '{{"id":2}}')''')
        self.assertEqual(spark.table(table).count(), 2)
        self.assertFalse(spark.table(table).schema['id'].nullable)
        spark.sql("SELECT '001' AS id, CAST(0 AS DECIMAL(20,4)) AS price, 'keep' AS raw "
                  "UNION ALL SELECT '003', CAST(12.3400 AS DECIMAL(20,4)), 'new'").createOrReplaceTempView('incoming')
        merge = (f'MERGE INTO {table} t USING incoming s ON t.id = s.id '
                 'WHEN NOT MATCHED THEN INSERT *')
        spark.sql(merge)
        spark.sql(merge)
        self.assertEqual(spark.table(table).count(), 3)
        # Bounded synthetic result only; never collect the real input corpus.
        rows = {r.id: r.asDict() for r in spark.table(table).limit(4).collect()}
        self.assertEqual(set(rows), {'001', '2', '003'})
        self.assertEqual(str(rows['001']['price']), '0.0000')
        self.assertIsNone(rows['2']['price'])
        self.assertEqual(json.loads(rows['001']['raw'])['unknown'], {'k': 1})
        spark.sql(f'ALTER TABLE {table} ADD COLUMN smoke_note STRING')
        self.assertEqual(spark.sql(f'SELECT count(*) FROM {table} WHERE smoke_note IS NULL').first()[0], 3)
        snapshots = [r.asDict() for r in spark.sql(
            f'SELECT snapshot_id, operation FROM {table}.snapshots ORDER BY committed_at').limit(20).collect()]
        self.assertGreaterEqual(len(snapshots), 2)
        REPORT.update(table=table, synthetic_initial_rows=2, synthetic_final_rows=3,
                      insert_only_merge_retry_passed=True, additive_schema_evolution_passed=True,
                      snapshots=snapshots, silver_pilot_transformed=False)


def main():
    start = time.monotonic()
    done = threading.Event()
    memory_samples = []

    def sample():
        while not done.is_set():
            try:
                value = int(Path('/sys/fs/cgroup/memory.current').read_text())
                memory_samples.append(value)
            except OSError:
                pass
            done.wait(0.2)

    thread = threading.Thread(target=sample, daemon=True)
    thread.start()
    try:
        result = unittest.TextTestRunner(verbosity=2).run(
            unittest.defaultTestLoader.loadTestsFromTestCase(SparkIcebergSmoke))
    finally:
        done.set()
        thread.join()
    REPORT.update(status='passed' if result.wasSuccessful() else 'failed',
                  tests_run=result.testsRun, failures=len(result.failures), errors=len(result.errors),
                  wall_seconds=time.monotonic() - start,
                  cgroup_sampled_peak_bytes=max(memory_samples, default=None),
                  memory_samples=len(memory_samples))
    for name in ['memory.max', 'memory.peak', 'memory.events', 'cpu.max']:
        path = Path('/sys/fs/cgroup') / name
        REPORT[name] = path.read_text().strip() if path.is_file() else None
    report_dir = Path('/workspace/reports') / os.environ['SILVER_RUN_ID']
    report_dir.mkdir(exist_ok=True)
    with (report_dir / 'smoke.json').open('x') as stream:
        json.dump(REPORT, stream, indent=2)
    print(json.dumps(REPORT, indent=2))
    return 0 if result.wasSuccessful() else 1


if __name__ == '__main__':
    sys.exit(main())
