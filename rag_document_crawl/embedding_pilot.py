from __future__ import annotations
import argparse, hashlib, json, math, re
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path
from .license_gate import check_operation

TOK=re.compile(r'\w+',re.UNICODE)
def tok(s): return TOK.findall((s or '').lower())
def read(p): return [json.loads(x) for x in Path(p).read_text(encoding='utf-8').splitlines() if x.strip()]
def write(rows,p): Path(p).parent.mkdir(parents=True,exist_ok=True); Path(p).write_text(''.join(json.dumps(x,ensure_ascii=False,sort_keys=True)+'\n' for x in rows),encoding='utf-8')
def cosine(a,b): return sum(a.get(k,0)*b.get(k,0) for k in set(a)|set(b))
def vectorize(docs,max_vocab=8192):
 dfs=Counter(); tfs=[]
 for d in docs:
  c=Counter(tok((d.get('title') or '')+' '+(d.get('text') or ''))); tfs.append(c); dfs.update(c.keys())
 terms=sorted(dfs,key=lambda x:(-dfs[x],x))[:max_vocab]; ids={t:i for i,t in enumerate(terms)}; n=len(docs); vecs=[]
 for c in tfs:
  v={}; norm=0
  for t,f in c.items():
   if t in ids:
    w=(1+math.log(f))*math.log((n+1)/(dfs[t]+1)); v[str(ids[t])]=w; norm+=w*w
  norm=math.sqrt(norm) or 1
  vecs.append({k:round(vv/norm,12) for k,vv in v.items()})
 return vecs,ids

def build(source,out,batch_id,subset=200):
 source=Path(source); out=Path(out); manifest=json.loads((source/'manifest.json').read_text(encoding='utf-8')); input_file=source/'documents.jsonl' if (source/'documents.jsonl').exists() else source/'chunks.jsonl'; docs=sorted(read(input_file),key=lambda x:x.get('chunk_id') or x['document_id'])[:subset]
 for d in docs:
  for op in ('embed','store_vector'):
   dec=check_operation(manifest,op,d.get('source_name'))
   if not dec.allowed: raise SystemExit(f'{op} blocked: {dec.reason}')
 vecs,vocab=vectorize(docs); rows=[]
 for d,v in zip(docs,vecs): rows.append({'vector_id':'vec-'+hashlib.sha256(d['document_id'].encode()).hexdigest()[:24],'chunk_id':d.get('document_id'),'parent_document_id':d.get('parent_document_id') or d['document_id'],'document_id':d['document_id'],'product_key':d.get('product_key'),'content_hash':d.get('content_hash'),'source_name':d.get('source_name'),'source_url':d.get('source_url'),'batch_id':batch_id,'source_batch_id':d.get('batch_id'),'embedding_model':'tfidf_local_v1','vector_dimension':len(vocab),'nonzero_count':len(v),'vector':v,'license_status':'approved','retrieval_status':'quarantined','activation_status':'not_activated','pilot_only':True})
 def score(q):
  qv={str(vocab[t]):1.0 for t in tok(q) if t in vocab}; norm=math.sqrt(sum(x*x for x in qv.values())) or 1.0; qv={k:v/norm for k,v in qv.items()}; return sorted([(i,cosine(qv,r['vector'])) for i,r in enumerate(rows)],key=lambda x:(-x[1],x[0]))
 hits=Counter(); examples=[]
 for r in rows:
  ranked=score(next(d.get('title','') for d in docs if d['document_id']==r['document_id'])); top=[rows[i]['document_id'] for i,s in ranked[:5] if s>0]
  for k in (1,3,5): hits[k]+=r['document_id'] in top[:k]
  if len(examples)<10: examples.append({'document_id':r['document_id'],'top1':top[0] if top else None,'top1_hit':bool(top and top[0]==r['document_id'])})
 bench={'benchmark':'tfidf_vector_similarity_pilot','queries':len(rows),'vector_dimension':len(vocab),'hit_at_k':{f'hit@{k}':hits[k]/len(rows) for k in (1,3,5)},'examples':examples,'note':'Pilot only; not production relevance validation.'}
 write(rows,out/'vectors.jsonl'); (out/'vectors.json').write_text(json.dumps(rows,ensure_ascii=False,indent=2)+'\n',encoding='utf-8'); report={'batch_id':batch_id,'source_batch_id':manifest.get('batch_id'),'pilot_only':True,'input_documents':len(docs),'vectors':len(rows),'embedding_model':'tfidf_local_v1','vocabulary_size':len(vocab),'license_status':'approved','retrieval_status':{'quarantined':len(rows)},'activation_status':'not_activated','approved_for_active_retrieval':0,'vector_store_created':False,'benchmark':bench}; out.mkdir(parents=True,exist_ok=True)
 for n,o in [('manifest.json',report),('reconciliation.json',report),('vector_benchmark.json',bench)]: (out/n).write_text(json.dumps(o,ensure_ascii=False,indent=2)+'\n',encoding='utf-8')
 (out/'README.md').write_text(f'# Embedding pilot\n\n{len(rows)} records, local TF-IDF vectors, no production activation.\n',encoding='utf-8'); (out/'_SUCCESS').write_text(json.dumps({'batch_id':batch_id,'completed_at':datetime.now(timezone.utc).isoformat()})+'\n',encoding='utf-8'); return report

def main():
 p=argparse.ArgumentParser();p.add_argument('--source',required=True);p.add_argument('--out',required=True);p.add_argument('--batch-id',required=True);p.add_argument('--subset',type=int,default=200);a=p.parse_args();print(json.dumps(build(a.source,a.out,a.batch_id,a.subset),ensure_ascii=False,indent=2))
if __name__=='__main__':main()
