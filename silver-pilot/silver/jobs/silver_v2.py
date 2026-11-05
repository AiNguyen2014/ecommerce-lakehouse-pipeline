"""Atomic Silver v2 local CLI. Default: verified read-only host validation."""
import argparse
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
    p.add_argument('--spark-master',help='Default: inherit the existing spark-submit master and resource settings')
    p.add_argument('--write-iceberg',action='store_true')
    p.add_argument('--warehouse',default='file:///output/warehouse')
    p.add_argument('--catalog',default='silver_v2_local')
    p.add_argument('--namespace',default='silver_v2_test')
    return p


if __name__=='__main__':
    args=parser().parse_args()
    if args.write_iceberg and not args.spark: raise SystemExit('--write-iceberg requires --spark and successful local preflight')
    config=core.load_config(args.config)
    if args.spark:
        from v2.spark_pipeline import run
        run(config,args)
    else:
        from v2.audit import run
        run(config,args.repo_root,args.output,args.representative,args.export_preview)
