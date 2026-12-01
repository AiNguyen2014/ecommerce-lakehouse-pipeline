from __future__ import annotations
import argparse,json
from collections import Counter
from datetime import datetime,timezone
from pathlib import Path

def read(p): return [json.loads(x) for x in Path(p).read_text(encoding='utf-8').splitlines() if x.strip()]
def write(rows,p): Path(p).parent.mkdir(parents=True,exist_ok=True); Path(p).write_text(''.join(json.dumps(x,ensure_ascii=False,sort_keys=True)+'\n' for x in rows),encoding='utf-8')
def build(source,review,out,batch_id):
 docs={x['document_id']:x for x in read(Path(source)/'documents.jsonl')}; labels={x['document_id']:x for x in read(review)}
 rows=[]; excluded=[]
 for did,l in labels.items():
  if did not in docs: raise ValueError('review id missing from source: '+did)
  d=dict(docs[did]); decision=l.get('review_decision')
  if decision=='curated':
   d.update({'batch_id':batch_id,'source_batch_id':docs[did].get('batch_id'),'parent_document_id':docs[did].get('parent_document_id') or did,'review_decision':'curated_candidate','review_reason':l.get('review_reason'),'reviewed_at':l.get('reviewed_at'),'reviewer_scope':l.get('reviewer_scope'),'document_scope':l.get('scope_decision','product'),'retrieval_status':'quarantined','license_status':'pending'})
   rows.append(d)
  else: excluded.append({'document_id':did,'review_decision':decision,'scope_decision':l.get('scope_decision'),'reason':l.get('review_reason')})
 rows.sort(key=lambda x:x['document_id']); out=Path(out); write(rows,out/'documents.jsonl'); (out/'documents.json').write_text(json.dumps(rows,ensure_ascii=False,indent=2)+'\n',encoding='utf-8')
 summary={'batch_id':batch_id,'source_batch_id':next(iter(docs.values())).get('batch_id'),'input_documents':len(docs),'reviewed_records':len(labels),'curated_candidates':len(rows),'excluded_records':len(excluded),'document_type_counts':dict(Counter(x['document_type'] for x in rows)),'scope_counts':dict(Counter(x['document_scope'] for x in rows)),'review_decisions':{'curated_candidate':len(rows),'quarantine':len(excluded)},'retrieval_status':{'quarantined':len(rows)},'license_status':'pending','approved_for_active_retrieval':0,'approved_for_chunking':0,'excluded_report':'excluded_quarantine.jsonl','limitations':['AI review was offline revision2 review','candidate only, not active retrieval','license pending','warranty candidates excluded from curated output']}
 out.mkdir(parents=True,exist_ok=True); (out/'manifest.json').write_text(json.dumps(summary,ensure_ascii=False,indent=2)+'\n',encoding='utf-8'); (out/'reconciliation.json').write_text(json.dumps(summary,ensure_ascii=False,indent=2)+'\n',encoding='utf-8'); write(excluded,out/'excluded_quarantine.jsonl'); (out/'README.md').write_text(f'# Curated candidate v1\n\nThis batch contains {len(rows)} AI-reviewed curated candidates. They remain quarantine-only because license is pending and the AI review did not approve active retrieval, chunking, or embedding. Warranty candidates were excluded. Source batch remains immutable.\n',encoding='utf-8'); (out/'_SUCCESS').write_text(json.dumps({'batch_id':batch_id,'completed_at':datetime.now(timezone.utc).isoformat()})+'\n',encoding='utf-8'); return summary
def main():
 p=argparse.ArgumentParser();p.add_argument('--source',required=True);p.add_argument('--review',required=True);p.add_argument('--out',required=True);p.add_argument('--batch-id',required=True);a=p.parse_args();print(json.dumps(build(a.source,a.review,a.out,a.batch_id),ensure_ascii=False,indent=2))
if __name__=='__main__':main()
