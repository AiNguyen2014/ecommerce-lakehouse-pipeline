"""Independent query-label benchmark and retrieval safety metrics."""
from __future__ import annotations
from collections import Counter, defaultdict

REQUIRED=('query_id','query_text','acceptable_document_ids','query_type','difficulty','relevant_scope','label_source')

def validate_queries(queries):
    errors=[]; seen=set()
    for q in queries:
        missing=[k for k in REQUIRED if k not in q]
        if missing: errors.append(f'{q.get("query_id")}:missing:{",".join(missing)}')
        if q.get('query_id') in seen: errors.append(f'duplicate_query:{q.get("query_id")}')
        seen.add(q.get('query_id'))
        if not q.get('acceptable_document_ids'): errors.append(f'{q.get("query_id")}:empty_labels')
        if q.get('label_source') in {None,'title_derived','self_retrieval'}: errors.append(f'{q.get("query_id")}:non_independent_label')
    return errors

def evaluate(queries, results_by_query, rows_by_id):
    metrics=Counter(); breakdown=defaultdict(lambda: Counter()); details=[]
    for q in queries:
        qid=q['query_id']; acceptable=set(q['acceptable_document_ids']); ranked=results_by_query.get(qid,[])
        ids=[x.get('document_id') or x.get('parent_document_id') for x in ranked]
        first=next((i for i,x in enumerate(ids) if x in acceptable), None)
        metrics['queries']+=1
        for k in (1,3,5): metrics[f'hit@{k}'] += first is not None and first < k
        metrics['mrr'] += 1/(first+1) if first is not None else 0
        top=ranked[0] if ranked else {}
        if top and top.get('product_key') not in {rows_by_id.get(i,{}).get('product_key') for i in acceptable}: metrics['cross_product_errors']+=1
        if top and top.get('retrieval_status') != 'quarantined': metrics['quarantine_leakage']+=1
        if top and top.get('source_url') is None: metrics['provenance_errors']+=1
        key=q.get('query_type','unknown'); breakdown[key]['queries']+=1; breakdown[key]['hit@1'] += first is not None and first < 1
        details.append({'query_id':qid,'top1':ids[0] if ids else None,'acceptable_document_ids':sorted(acceptable),'hit_rank':None if first is None else first+1})
    n=metrics['queries'] or 1
    out={k:(v/n if k.startswith('hit@') or k=='mrr' else v) for k,v in metrics.items()}
    out['breakdown']={k:{'queries':v['queries'],'hit@1':v['hit@1']/v['queries']} for k,v in breakdown.items()}
    out['details']=details; out['benchmark']='independent_query_benchmark_v1'; return out
