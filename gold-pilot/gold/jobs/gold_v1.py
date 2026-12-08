"""Gold v1 CLI: pin a Silver production snapshot and publish one Gold table."""
import argparse
import json
import os
import sys
import traceback
from pathlib import Path

REPO = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(REPO / 'silver-pilot'))
sys.path.insert(0, str(REPO / 'gold-pilot'))
from urllib.parse import urlsplit

from gold.v2 import gold_spark  # noqa: E402


def parser():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('--spark', action='store_true')
    p.add_argument('--write-iceberg', action='store_true')
    p.add_argument('--spark-master', default=os.environ.get('SILVER_V2_EXPECTED_MASTER'))
    p.add_argument('--silver-config', required=True,
                   help='Silver v2 config used for taxonomy/dictionary, e.g. '
                        'silver-pilot/silver/v2/config/silver_v2.json')
    p.add_argument('--config', help='Gold config path (policy hash input)')
    p.add_argument('--silver-catalog', default='silver_v2_local')
    p.add_argument('--silver-namespace', required=True)
    p.add_argument('--silver-table', default='publication_v2')
    p.add_argument('--silver-warehouse', required=True,
                   help='Warehouse of the pinned Silver publication')
    p.add_argument('--gold-catalog', default='gold_v1_local')
    p.add_argument('--gold-namespace', required=True)
    p.add_argument('--warehouse', default='s3a://lakehouse-gold')
    p.add_argument('--output', required=True, type=Path)
    p.add_argument('--snapshot-id', type=int, default=None,
                   help='Optional explicit pin; must equal refs/main')
    return p


def preflight(args):
    """Host-readable gates before any Spark JVM is created."""
    if not args.spark:
        raise SystemExit('gold_v1 requires --spark')
    if not args.write_iceberg:
        raise SystemExit('gold_v1 requires --write-iceberg (Gold is the publish boundary)')
    master = args.spark_master or os.environ.get('GOLD_EXPECTED_MASTER', 'spark://spark-master-o3fs:7077')
    if master not in ('local[1]', 'local[2]') and not master.startswith('spark://'):
        raise SystemExit('gold_v1: unsupported Spark master')
    source = gold_spark.silver_table(args.silver_catalog, args.silver_namespace,
                                     args.silver_table)
    target = gold_spark.validate_namespace(args.gold_catalog, args.gold_namespace)
    sw = urlsplit(args.silver_warehouse)
    gw = urlsplit(args.warehouse)
    # S3 warehouses compare bucket+path; local file warehouses resolve the path.
    if sw.scheme in ('s3', 's3a', 'o3fs') and gw.scheme == sw.scheme:
        if (sw.netloc, sw.path) == (gw.netloc, gw.path):
            raise SystemExit('gold_v1: Gold warehouse must be separate from Silver')
    elif sw.scheme == 'file' and gw.scheme == 'file' and Path(sw.path).resolve() == Path(gw.path).resolve():
        raise SystemExit('gold_v1: Gold warehouse must be separate from Silver')
    if args.output.exists():
        raise SystemExit('gold_v1: fresh output directory required')
    return {'silver_table': source, 'gold_table': target, 'master': master}


if __name__ == '__main__':
    args = parser().parse_args()
    # The source tree is mounted read-only in Spark containers. Keep the
    # generated/default policy under the writable shared report mount instead.
    args.config = args.config or '/run-reports/gold_v1_policy.json'
    Path(args.config).parent.mkdir(parents=True, exist_ok=True)
    if not Path(args.config).exists():
        Path(args.config).write_text(json.dumps(
            {'version': '1.0.0',
             'scope': 'Gold v1 as-of-Silver snapshot publication; '
                      'embeddings, recommendations and webui events are out of scope'},
            indent=2), encoding='utf-8')
    summary = preflight(args)
    print(json.dumps({'status': 'PREFLIGHT_OK', **summary}, ensure_ascii=True))
    try:
        result = gold_spark.run(args)
    except BaseException:
        traceback.print_exc()
        raise
    report_path = args.output / 'gold_execution_report.json'
    if not report_path.is_file():
        raise SystemExit('gold_v1: publication completed without execution report')
    report = json.loads(report_path.read_text(encoding='utf-8'))
    if report.get('status') not in ('COMMITTED_AND_RECONCILED_SINGLE_TABLE',
                                    'IDEMPOTENT_RECONCILED_NO_WRITE'):
        raise SystemExit('gold_v1: invalid publication status in execution report')
    if not isinstance(result, dict) or result.get('status') != report.get('status'):
        raise SystemExit('gold_v1: run result/report status mismatch')
