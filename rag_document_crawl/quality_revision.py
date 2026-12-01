"""Deterministic quality revision for retailer evidence candidates."""
from __future__ import annotations
import argparse, json, re, hashlib
from collections import Counter, defaultdict
from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import unquote, urlsplit

_STOP = {'www','com','vn','html','chinh','hang','moi','gia','tot','nhat','sale','deal','online'}
_GENERIC = {'the','pro','plus','max','mini','air','new','den','bac','xam','xanh','do','trang'}
_MODEL = re.compile(r'(?i)(?=[a-z]*\d|\d)[a-z0-9]+(?:[-_][a-z0-9]+)*')
_PROMO = re.compile(r'(?i)\b(khuyến\s*mãi|ưu\s*đãi|trả\s*góp|giao\s*hàng|đổi\s*mới\s*\d+\s*ngày)\b')


def tokens(s):
    return [x.lower() for x in re.findall(r'[a-z0-9]+', unquote(s or '').lower()) if x not in _STOP]

def identity_validation(doc):
    title=tokens(doc.get('title')); slug=tokens(urlsplit(doc.get('source_url','')).path)
    strong=[x for x in title if len(x)>=3 and (any(c.isdigit() for c in x) or '-' in x)]
    overlap=set(strong)&set(slug)
    conflicts=[x for x in strong if x not in set(slug)]
    if not strong or not slug: status='uncertain'; reason='insufficient strong title/url model tokens'
    elif overlap: status='matched'; reason='strong model token overlap'
    elif conflicts: status='uncertain'; reason='title model tokens absent from URL slug; needs authoritative check'
    else: status='uncertain'; reason='no deterministic model token confirmation'
    return {'mapping_validation':status,'mapping_validation_reason':reason,'title_tokens':title,'url_tokens':slug,'strong_model_tokens':strong}

def read(p): return [json.loads(x) for x in Path(p).read_text(encoding='utf-8').splitlines() if x.strip()]
def write(rows,p): Path(p).parent.mkdir(parents=True,exist_ok=True); Path(p).write_text(''.join(json.dumps(x,ensure_ascii=False,sort_keys=True)+'\n' for x in rows),encoding='utf-8')

def build(source, out, batch_id):
    source=Path(source); out=Path(out); docs=read(source/'documents.jsonl')
    groups=defaultdict(list)
    for d in docs: groups[d.get('content_hash','')].append(d)
    rows=[]; dup_report=[]; map_report=[]; warranty_report=[]
    for h,members in groups.items():
        keys={x.get('product_key') for x in members}; hosts={x.get('source_name') for x in members}
        if len(members)==1: scope='product_specific'; reason='unique content hash'
        elif any(_PROMO.search(x.get('text','')) for x in members): scope='retailer_policy_or_promotion'; reason='shared hash with promotion/policy signal'
        else: scope='unresolved_shared_content'; reason='shared hash across product keys; authoritative review required'
        gid='hash-'+hashlib.sha256(h.encode()).hexdigest()[:16]
        if len(members)>1: dup_report.append({'duplicate_group_id':gid,'content_hash':h,'group_size':len(members),'product_keys':sorted(keys),'hosts':sorted(hosts),'scope':scope,'reason':reason,'document_ids':sorted(x['document_id'] for x in members)})
    by_hash={x['content_hash']:x for x in dup_report}
    for d in docs:
        r=dict(d); iv=identity_validation(d); r.update(iv)
        g=by_hash.get(d.get('content_hash'))
        if g: r.update({'duplicate_group_id':g['duplicate_group_id'],'duplicate_group_size':g['group_size'],'duplicate_hash_scope':g['scope'],'duplicate_scope_reason':g['reason']})
        else: r.update({'duplicate_group_id':None,'duplicate_group_size':1,'duplicate_hash_scope':'product_specific','duplicate_scope_reason':'unique content hash'})
        r['batch_id']=batch_id; r['source_batch_id']=d.get('batch_id'); r['retrieval_status']='quarantined'; r['license_status']='pending'; r['document_scope']='product_scoped_candidate' if d['document_type']=='spec_sheet' else 'claim_dominant_candidate'
        r['reprocess_status']='raw_cache_not_reprocessed'; r['review_decision']='quarantine'
        if d['document_type'] in {'warranty', 'warranty_claim'}:
            r['segment_integrity']='needs_source_row_reextraction'; r['warranty_scope']='claim_dominant_candidate'
            warranty_report.append({'document_id':d['document_id'],'segment_integrity':r['segment_integrity'],'decision':'quarantine'})
        rows.append(r)
        map_report.append({'document_id':d['document_id'],**iv})
    rows.sort(key=lambda x:x['document_id']); write(rows,out/'documents.jsonl'); (out/'documents.json').write_text(json.dumps(rows,ensure_ascii=False,indent=2)+'\n',encoding='utf-8')
    report={'batch_id':batch_id,'source_batch_id':next((x.get('batch_id') for x in docs),None),'input_documents':len(docs),'output_documents':len(rows),'document_type_counts':dict(Counter(x['document_type'] for x in rows)),'scope_counts':dict(Counter(x['document_scope'] for x in rows)),'mapping_validation':dict(Counter(x['mapping_validation'] for x in rows)),'duplicate_hash_scope':dict(Counter(x.get('duplicate_hash_scope') for x in rows)),'duplicate_hash_groups':len(dup_report),'warranty_segment_integrity':dict(Counter(x['segment_integrity'] for x in warranty_report)),'review_decisions':{'quarantine':len(rows)},'retrieval_status':{'quarantined':len(rows)},'license_status':'pending','gold_snapshot_id':next((x.get('gold_snapshot_id') for x in rows if x.get('gold_snapshot_id')),None),'source_snapshot_id':'not_applicable: source Batch B has null source_snapshot_id; derived from Gold snapshot','limitations':['No live source fetch in revision','No authoritative product reference','Warranty source-row re-extraction pending','License pending']}
    out.mkdir(parents=True,exist_ok=True)
    for name,obj in [('manifest.json',report),('reconciliation.json',report)]: (out/name).write_text(json.dumps(obj,ensure_ascii=False,indent=2)+'\n',encoding='utf-8')
    (out/'mapping_report.json').write_text(json.dumps({'records':map_report},ensure_ascii=False,indent=2)+'\n',encoding='utf-8')
    (out/'duplicate_report.json').write_text(json.dumps({'groups':dup_report},ensure_ascii=False,indent=2)+'\n',encoding='utf-8')
    (out/'warranty_report.json').write_text(json.dumps({'records':warranty_report},ensure_ascii=False,indent=2)+'\n',encoding='utf-8')
    (out/'README.md').write_text(f'# Quality revision quarantine batch\n\nBatch `{batch_id}` applies deterministic identity and shared-hash quality signals. It does not approve records, re-fetch sources, chunk, embed, or activate retrieval. Previous batches remain immutable.\n',encoding='utf-8')
    (out/'_SUCCESS').write_text(json.dumps({'batch_id':batch_id,'completed_at':datetime.now(timezone.utc).isoformat()})+'\n',encoding='utf-8')
    return report

def main():
 p=argparse.ArgumentParser(); p.add_argument('--source',required=True); p.add_argument('--out',required=True); p.add_argument('--batch-id',required=True); a=p.parse_args(); print(json.dumps(build(a.source,a.out,a.batch_id),ensure_ascii=False,indent=2))
if __name__=='__main__': main()
