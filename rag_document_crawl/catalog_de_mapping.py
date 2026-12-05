from __future__ import annotations
import argparse,json,re
from collections import defaultdict,Counter
from pathlib import Path
from urllib.parse import urlsplit,urlunsplit

ROOT=Path(__file__).resolve().parent.parent
DOMAINS={'www.phucanh.vn':'phucanh','cellphones.com.vn':'cellphones','thuancomputer.com':'thuancomputer','hoanghamobile.com':'hoanghamobile'}
def norm_url(value):
 if not value:return ''
 s=str(value).strip()
 if not s.startswith(('http://','https://')): s='https://'+s.lstrip('/')
 u=urlsplit(s); host=u.netloc.lower().removeprefix('www.')
 path=re.sub(r'/+','/',u.path).rstrip('/').lower()
 return urlunsplit(('https',host,path,'',''))
def read_jsonl(p): return [json.loads(x) for x in Path(p).read_text(encoding='utf-8').splitlines() if x.strip()]
def catalog_id(r):
 for k in ('catalog_product_id','product_id','item_id','sku'):
  if r.get(k) not in (None,''): return str(r[k]),k
 return None,None
def build(sample,processed,out,batch):
 de=read_jsonl(sample); cat=[]
 for domain,folder in DOMAINS.items():
  for p in Path(processed,folder).glob('**/products_*.json'):
   try: rows=json.loads(p.read_text(encoding='utf-8'))
   except Exception: continue
   if not isinstance(rows,list): continue
   for r in rows:
    cid,field=catalog_id(r); url=norm_url(r.get('product_url') or r.get('source_url') or r.get('canonical_url'))
    if cid and url: cat.append({'catalog_product_id':cid,'catalog_id_field':field,'source_name':domain,'catalog_url':r.get('product_url') or r.get('source_url'),'catalog_title':r.get('product_name') or r.get('name'),'url_key':url,'catalog_file':str(p.relative_to(ROOT))})
 byurl=defaultdict(list)
 for r in cat: byurl[(r['source_name'],r['url_key'])].append(r)
 outrows=[]; counts=Counter()
 for d in de:
  key=(d['source_name'],norm_url(d.get('source_url'))); matches=byurl.get(key,[])
  unique={(m['catalog_product_id'],m['source_name']) for m in matches}
  if len(unique)==1:
   m=matches[0]; status='matched'; method='exact_normalized_source_url'; conf='high'
  elif len(unique)>1:
   m=matches[0]; status='ambiguous'; method='exact_url_multiple_catalog_ids'; conf='none'
  else:
   m={}; status='unmatched'; method='no_exact_catalog_url_match'; conf='none'
  counts[status]+=1
  outrows.append({'catalog_product_id':m.get('catalog_product_id'),'de_product_key':d.get('product_key'),'source_name':d.get('source_name'),'catalog_title':m.get('catalog_title'),'catalog_url':m.get('catalog_url'),'de_title':d.get('title'),'de_source_url':d.get('source_url'),'document_id':d.get('document_id'),'mapping_status':status,'mapping_method':method,'mapping_confidence':conf,'catalog_id_field':m.get('catalog_id_field'),'catalog_file':m.get('catalog_file'),'handoff_batch_id':batch})
 outp=Path(out);outp.mkdir(parents=True,exist_ok=True)
 with (outp/'catalog_product_to_de_product.jsonl').open('w',encoding='utf-8') as f:
  for r in outrows:f.write(json.dumps(r,ensure_ascii=False,sort_keys=True)+'\n')
 manifest={'mapping_batch_id':batch,'source_handoff_sample':str(Path(sample).relative_to(ROOT)),'record_count':len(outrows),'status_counts':dict(counts),'coverage':counts['matched']/len(outrows) if outrows else 0,'domains':sorted(DOMAINS),'mapping_policy':'exact normalized source URL only; ambiguous/unmatched are never guessed','production_import':False,'activation_status':'not_activated'}
 for n,obj in [('manifest.json',manifest),('reconciliation.json',manifest)]: (outp/n).write_text(json.dumps(obj,ensure_ascii=False,indent=2)+'\n',encoding='utf-8')
 (outp/'schema.json').write_text(json.dumps({'schema_version':'catalog-de-mapping/v1','required_fields':['catalog_product_id','de_product_key','source_name','mapping_status'],'statuses':['matched','ambiguous','unmatched']},indent=2)+'\n',encoding='utf-8')
 (outp/'README.md').write_text('# Catalog to DE product mapping\n\nExact normalized source-URL matches only. Review ambiguous/unmatched rows before Agent use.\n',encoding='utf-8');(outp/'_SUCCESS').write_text(json.dumps({'mapping_batch_id':batch})+'\n',encoding='utf-8');return manifest
def main():
 p=argparse.ArgumentParser();p.add_argument('--sample',required=True);p.add_argument('--processed',default=str(ROOT/'data/processed'));p.add_argument('--out',required=True);p.add_argument('--batch-id',required=True);a=p.parse_args();print(json.dumps(build(a.sample,a.processed,a.out,a.batch_id),ensure_ascii=False,indent=2))
if __name__=='__main__':main()
