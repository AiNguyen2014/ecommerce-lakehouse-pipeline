from __future__ import annotations
import argparse
from pathlib import Path
from .batch_builders import build_official_batch, build_retailer_batch

def main(argv=None):
    p=argparse.ArgumentParser()
    p.add_argument('--source',required=True)
    p.add_argument('--output-root',default='data/rag_document_crawl')
    p.add_argument('--official-batch-id',default='rag-official-documents-20261128')
    p.add_argument('--retailer-batch-id',default='rag-retailer-evidence-curated-20261128')
    a=p.parse_args(argv); source=Path(a.source); root=Path(a.output_root)
    oa=root/f'batch={a.official_batch_id}'; rb=root/f'batch={a.retailer_batch_id}'
    for out in (oa,rb):
        if (out/'_SUCCESS').exists(): raise SystemExit(f'already finalized: {out}')
    o=build_official_batch(source,oa,a.official_batch_id)
    r=build_retailer_batch(source,rb,a.retailer_batch_id)
    print('official:',o); print('retailer:',r)
    return 0
if __name__=='__main__': raise SystemExit(main())
