from __future__ import annotations
import argparse,json
from collections import Counter
from datetime import datetime,timezone
from pathlib import Path

def read(p): return [json.loads(x) for x in Path(p).read_text(encoding='utf-8').splitlines() if x.strip()]
def write(rows,p): Path(p).parent.mkdir(parents=True,exist_ok=True); Path(p).write_text(''.join(json.dumps(x,ensure_ascii=False,sort_keys=True)+'\n' for x in rows),encoding='utf-8')
def build(source,approval,out,batch_id):
 docs=read(Path(source)/'documents.jsonl'); a=json.loads(Path(approval).read_text(encoding='utf-8')); domains=set(a.get('approved_domains',[])); ops=a.get('permitted_operations',{})
 missing=sorted({d.get('source_name') for d in docs}-domains)
 if a.get('license_status')!='approved' or missing or not all(ops.get(k) is True for k in ('store_text','clean_text','chunk','embed','store_vector','cite_source','display_excerpt')): raise SystemExit(f'license promotion blocked: missing_domains={missing}')
 rows=[]
 for d in docs:
  if d.get('document_type')!='spec_sheet' or d.get('document_scope')!='product' or d.get('review_decision')!='curated_candidate': raise SystemExit('promotion blocked by record scope/review')
  r=dict(d); r.update({'batch_id':batch_id,'source_batch_id':d.get('batch_id'),'license_status':'approved','retrieval_status':'quarantined','retrieval_status_reason':'licensed_but_not_activated','approved_domains':sorted(domains),'permitted_operations':ops,'license_approval_reference':a['approval_reference'],'license_approved_at':a['approved_at'],'activation_status':'not_activated'}); rows.append(r)
 rows.sort(key=lambda x:x['document_id']); out=Path(out); write(rows,out/'documents.jsonl'); (out/'documents.json').write_text(json.dumps(rows,ensure_ascii=False,indent=2)+'\n',encoding='utf-8')
 report={'batch_id':batch_id,'source_batch_id':docs[0].get('batch_id'),'input_documents':len(docs),'output_documents':len(rows),'document_type_counts':dict(Counter(x['document_type'] for x in rows)),'source_domains':dict(Counter(x['source_name'] for x in rows)),'license_status':'approved','approved_domains':sorted(domains),'permitted_operations':ops,'activation_status':'not_activated','retrieval_status':{'quarantined':len(rows)},'approved_for_active_retrieval':0,'approved_for_embedding':0,'limitations':['License approval recorded from user confirmation','Active retrieval remains disabled until separate activation decision']}
 out.mkdir(parents=True,exist_ok=True)
 for n in ('manifest.json','reconciliation.json'): (out/n).write_text(json.dumps(report,ensure_ascii=False,indent=2)+'\n',encoding='utf-8')
 (out/'README.md').write_text(f'# Licensed quarantine candidate\n\nThis batch contains {len(rows)} approved-license RAG candidates, but retrieval is not activated. All records remain quarantine-only pending separate activation.\n',encoding='utf-8'); (out/'_SUCCESS').write_text(json.dumps({'batch_id':batch_id,'completed_at':datetime.now(timezone.utc).isoformat()})+'\n',encoding='utf-8'); return report
def main():
 p=argparse.ArgumentParser();p.add_argument('--source',required=True);p.add_argument('--approval',required=True);p.add_argument('--out',required=True);p.add_argument('--batch-id',required=True);a=p.parse_args();print(json.dumps(build(a.source,a.approval,a.out,a.batch_id),ensure_ascii=False,indent=2))
if __name__=='__main__':main()
