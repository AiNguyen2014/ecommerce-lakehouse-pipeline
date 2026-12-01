from __future__ import annotations
import argparse, hashlib, json, re
from collections import Counter, defaultdict
from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import urlsplit
from .extract import extract_page

def read(p): return [json.loads(x) for x in Path(p).read_text(encoding='utf-8').splitlines() if x.strip()]
def write(rows,p): Path(p).parent.mkdir(parents=True,exist_ok=True); Path(p).write_text(''.join(json.dumps(x,ensure_ascii=False,sort_keys=True)+'\n' for x in rows),encoding='utf-8')
def toks(s): return set(re.findall(r'[a-z0-9]+', (s or '').lower()))
def raw_path(raw,url): return raw/(hashlib.sha256(url.encode()).hexdigest()+'.html')
def exact_warranty(doc,raw):
 p=raw_path(raw,doc.get('source_url',''))
 if not p.exists(): return [],'source_unavailable',''
 pages=extract_page(p.read_text(encoding='utf-8'),product_name=doc.get('title',''))
 page=next((x for x in pages if x.document_type=='warranty'),None)
 if not page: return [],'not_found',''
 return page.evidence_segments, 'exact_match' if page.evidence_segments else 'not_found', page.segment_source

def build(source,out,batch_id):
 source=Path(source); out=Path(out); docs=read(source/'documents.jsonl'); raw=source.parent/'batch=rag-full-current-products-20261127'/'raw'
 # Prefer the immutable full-crawl cache next to the derived batches.
 if not raw.exists(): raw=source/'raw'
 groups=defaultdict(list)
 for d in docs: groups[d.get('content_hash','')].append(d)
 dup=[]; by_hash={}
 for h,ms in groups.items():
  if len(ms)<2: continue
  keys={m.get('product_key') for m in ms}; scope='unresolved_shared_content'
  if len(keys)>1 and all(not re.search(r'(?i)khuyến|ưu đãi|trả góp|giao hàng',m.get('text','')) for m in ms): scope='unresolved_shared_content'
  else: scope='retailer_policy_or_promotion'
  gid='hash-'+hashlib.sha256(h.encode()).hexdigest()[:16]; row={'duplicate_group_id':gid,'content_hash':h,'group_size':len(ms),'product_keys':sorted(keys),'scope':scope,'document_ids':sorted(m['document_id'] for m in ms)}; dup.append(row); by_hash[h]=row
 rows=[]; warranty=[]; mapping=[]
 for d in docs:
  r=dict(d); title=toks(d.get('title')); slug=toks(urlsplit(d.get('source_url','')).path); strong={x for x in title if len(x)>=3 and any(c.isdigit() for c in x)}; overlap=strong&slug; status='matched' if overlap else 'uncertain'; r.update({'batch_id':batch_id,'source_batch_id':d.get('batch_id'),'mapping_validation':status,'mapping_validation_reason':'strong model token overlap' if overlap else 'authoritative reference required','retrieval_status':'quarantined','license_status':'pending','review_decision':'quarantine','document_scope':'product_scoped_candidate' if d['document_type']=='spec_sheet' else 'claim_dominant_candidate','duplicate_group_id':by_hash.get(d.get('content_hash'),{}).get('duplicate_group_id'),'duplicate_group_size':by_hash.get(d.get('content_hash'),{}).get('group_size',1),'duplicate_scope':by_hash.get(d.get('content_hash'),{}).get('scope','product_specific')})
  mapping.append({'document_id':d['document_id'],'mapping_validation':status,'title_tokens':sorted(title),'url_tokens':sorted(slug),'action':'no_action' if status=='matched' else 'authoritative_reference_required'})
  if d['document_type']=='warranty_claim' or d['document_type']=='warranty':
   segs,st,src=exact_warranty(d,raw); r.update({'warranty_exact_segments':segs,'warranty_segment_status':st,'warranty_segment_source':src}); warranty.append({'document_id':d['document_id'],'status':st,'source':src,'segments':segs})
  rows.append(r)
 rows.sort(key=lambda x:x['document_id']); write(rows,out/'documents.jsonl'); (out/'documents.json').write_text(json.dumps(rows,ensure_ascii=False,indent=2)+'\n',encoding='utf-8')
 report={'batch_id':batch_id,'source_batch_id':docs[0].get('batch_id'),'input_documents':len(docs),'output_documents':len(rows),'document_type_counts':dict(Counter(d['document_type'] for d in rows)),'scope_counts':dict(Counter(d['document_scope'] for d in rows)),'mapping_validation':dict(Counter(d['mapping_validation'] for d in rows)),'duplicate_scope':dict(Counter(d['duplicate_scope'] for d in rows)),'duplicate_hash_groups':len(dup),'warranty_segment_status':dict(Counter(x['status'] for x in warranty)),'review_decisions':{'quarantine':len(rows)},'retrieval_status':{'quarantined':len(rows)},'license_status':'pending','gold_snapshot_id':next((d.get('gold_snapshot_id') for d in rows if d.get('gold_snapshot_id')),None),'source_snapshot_id':'not_applicable: source Batch B null; derived from Gold snapshot'}
 out.mkdir(parents=True,exist_ok=True)
 for n,o in [('manifest.json',report),('reconciliation.json',report)]: (out/n).write_text(json.dumps(o,ensure_ascii=False,indent=2)+'\n',encoding='utf-8')
 (out/'warranty_exact_report.json').write_text(json.dumps({'records':warranty},ensure_ascii=False,indent=2)+'\n',encoding='utf-8'); (out/'duplicate_scope_report.json').write_text(json.dumps({'groups':dup},ensure_ascii=False,indent=2)+'\n',encoding='utf-8'); (out/'mapping_action_report.json').write_text(json.dumps({'records':mapping},ensure_ascii=False,indent=2)+'\n',encoding='utf-8')
 (out/'README.md').write_text(f'# Revision 2 quarantine batch\n\n`{batch_id}` re-extracts warranty evidence from immutable raw HTML and adds mapping/duplicate action reports. No record is approved; license pending; no chunking or embedding.\n',encoding='utf-8'); (out/'_SUCCESS').write_text(json.dumps({'batch_id':batch_id,'completed_at':datetime.now(timezone.utc).isoformat()})+'\n',encoding='utf-8'); return report

def main():
 p=argparse.ArgumentParser(); p.add_argument('--source',required=True); p.add_argument('--out',required=True); p.add_argument('--batch-id',required=True); a=p.parse_args(); print(json.dumps(build(a.source,a.out,a.batch_id),ensure_ascii=False,indent=2))
if __name__=='__main__': main()
