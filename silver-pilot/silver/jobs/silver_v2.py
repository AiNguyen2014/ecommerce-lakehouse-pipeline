"""Atomic Silver v2 local CLI. Default: verified read-only host validation."""
import argparse
import os
import sys
from pathlib import Path

sys.path.insert(0,str(Path(__file__).resolve().parents[1]))
from v2 import core


def parser():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--config',type=Path)
    p.add_argument('--repo-root',type=Path,default=Path(__file__).resolve().parents[3])
    p.add_argument('--output',required=True,type=Path)
    p.add_argument('--representative',action='store_true')
    p.add_argument('--export-preview',action='store_true')
    p.add_argument('--spark',action='store_true')
    p.add_argument('--ozone',action='store_true',help='Read Bronze from the committed Ozone S3 transfer prefixes')
    p.add_argument('--ozone-endpoint',default=None,help='Default: OZONE_S3_ENDPOINT env (http://ozone-s3g:9878)')
    p.add_argument('--ozone-bucket',default=None,help='Default: OZONE_S3_BUCKET env (lakehouse-bronze)')
    p.add_argument('--spark-master',help='Default: inherit the existing spark-submit master and resource settings')
    p.add_argument('--write-iceberg',action='store_true')
    p.add_argument('--warehouse',default='file:///output/warehouse')
    p.add_argument('--catalog',default='silver_v2_local')
    p.add_argument('--namespace',default='silver_v2_test')
    p.add_argument('--batch-size',type=int,
                   default=int(os.environ.get('SILVER_V2_BATCH_SIZE','4')),
                   help='Maximum Bronze input units processed per batch')
    p.add_argument('--ingest-date',default=None,help='Filter: only process this ingest_date')
    p.add_argument('--batch-id',default=None,help='Filter: only process this batch_id')
    p.add_argument('--allowed-units',default=None,help='JSON list of units to process (source,category)')
    return p


if __name__=='__main__':
    args=parser().parse_args()
    if args.ozone and not args.spark: raise SystemExit('--ozone requires --spark (the Ozone reader stages into the Spark input)')
    if args.ozone: args.ozone_bucket=args.ozone_bucket or os.environ.get('OZONE_S3_BUCKET','lakehouse-bronze')
    if args.write_iceberg and not args.spark: raise SystemExit('--write-iceberg requires --spark and successful local preflight')
    config=core.load_config(args.config)
    if args.spark:
        from v2.spark_pipeline import run
        run(config,args)
    else:
        from v2.audit import run
        run(config,args.repo_root,args.output,args.representative,args.export_preview)
