"""Create an immutable reviewed-quarantine derivative from Batch B + AI labels."""
from __future__ import annotations
import argparse, json
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path

def read_jsonl(p): return [json.loads(x) for x in p.read_text(encoding='utf-8').splitlines() if x.strip()]
def write_jsonl(rows,p): p.parent.mkdir(parents=True,exist_ok=True); p.write_text(''.join(json.dumps(x,ensure_ascii=False,sort_keys=True)+'\n' for x in rows),encoding='utf-8')

def build(source, spec_labels, warranty_labels, out, batch_id):
    docs=read_jsonl(source/'documents.jsonl')
    specs={x['document_id']:x for x in read_jsonl(spec_labels)}
    wars={x['document_id']:x for x in read_jsonl(warranty_labels)}
    rows=[]; missing=[]
    for d in docs:
        label=specs.get(d['document_id']) if d['document_type']=='spec_sheet' else wars.get(d['document_id'])
        r=dict(d)
        r.update({'source_batch_id':d.get('batch_id'),'batch_id':batch_id,
                  'parent_document_id':d.get('parent_document_id') or d['document_id'],
                  'review_decision':label.get('review_decision') if label else 'not_reviewed',
                  'review_reason':label.get('review_reason') if label else 'outside_AI_quality_sample',
                  'reviewed_at':label.get('reviewed_at') if label else None,
                  'reviewer_scope':label.get('reviewer_scope') if label else None,
                  'retrieval_status':'quarantined','license_status':'pending'})
        if label:
            if d['document_type']=='spec_sheet':
                r.update({'mapping_decision':label['mapping_decision'],'text_fidelity_decision':label['text_fidelity_decision'],'contamination_decision':label['contamination_decision'],'document_scope':'product_scoped_candidate'})
            else:
                r.update({'claim_decision':label['claim_decision'],'warranty_scope':label['warranty_scope'],'document_scope':f"{label['warranty_scope']}_candidate"})
        else: missing.append(d['document_id'])
        rows.append(r)
    rows.sort(key=lambda x:x['document_id']); write_jsonl(rows,out/'documents.jsonl'); (out/'documents.json').write_text(json.dumps(rows,ensure_ascii=False,indent=2)+'\n',encoding='utf-8')
    summary={'batch_id':batch_id,'source_batch_id':json.loads((source/'manifest.json').read_text(encoding='utf-8'))['batch_id'],'input_documents':len(docs),'output_documents':len(rows),'reviewed_spec_records':len(specs),'reviewed_warranty_records':len(wars),'review_decisions':dict(Counter(x['review_decision'] for x in rows)),'spec_mapping_decisions':dict(Counter(x.get('mapping_decision') for x in rows if x['document_type']=='spec_sheet' and x.get('mapping_decision'))),'spec_fidelity_decisions':dict(Counter(x.get('text_fidelity_decision') for x in rows if x.get('text_fidelity_decision'))),'spec_contamination_decisions':dict(Counter(x.get('contamination_decision') for x in rows if x.get('contamination_decision'))),'warranty_scopes':dict(Counter(x.get('warranty_scope') for x in rows if x.get('warranty_scope'))),'missing_review_labels':len(missing),'approved_for_curated':0,'retrieval_status':{'quarantined':len(rows)},'license_status':'pending','source_snapshot_id':'not_applicable: source_snapshot_id was null in source Batch B; source batch derives from Gold product snapshot','gold_snapshot_id':next((x.get('gold_snapshot_id') for x in rows if x.get('gold_snapshot_id')),None),'review_limitations':['offline heuristic review only','no live source fetch','no authoritative product reference','license pending']}
    (out/'manifest.json').write_text(json.dumps(summary,ensure_ascii=False,indent=2)+'\n',encoding='utf-8'); (out/'reconciliation.json').write_text(json.dumps(summary,ensure_ascii=False,indent=2)+'\n',encoding='utf-8'); (out/'README.md').write_text(f"# Reviewed quarantine batch\n\nBatch `{batch_id}` is a derived, immutable-label output from Batch B. AI reviewed the 500 spec sample and 73 warranty candidates offline; all reviewed records remain quarantined and **0 records are approved**. This is not an active or chunking-ready corpus.\n",encoding='utf-8'); (out/'_SUCCESS').write_text(json.dumps({'batch_id':batch_id,'completed_at':datetime.now(timezone.utc).isoformat()})+'\n',encoding='utf-8'); return summary

def main():
 p=argparse.ArgumentParser(); p.add_argument('--source',required=True); p.add_argument('--spec',required=True); p.add_argument('--warranty',required=True); p.add_argument('--out',required=True); p.add_argument('--batch-id',required=True); a=p.parse_args(); print(json.dumps(build(Path(a.source),Path(a.spec),Path(a.warranty),Path(a.out),a.batch_id),ensure_ascii=False,indent=2))
if __name__=='__main__': main()
