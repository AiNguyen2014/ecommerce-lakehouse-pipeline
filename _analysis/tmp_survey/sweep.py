import json, collections, sys, os, glob
sys.stdout.reconfigure(encoding='utf-8')
BASE="d:/lakehouse-pipelines/data/processed"
for src in ["cellphones","fptshop","hoanghamobile","phongvu","phucanh","thuancomputer"]:
    print("="*80); print(src)
    for f in sorted(glob.glob(f"{BASE}/{src}/ingest_date=*/batch=*/products_*.json")):
        if os.path.basename(f).startswith(("_","products_accessories_.json")) and "accessories_" not in f: pass
        n=0; sk=collections.Counter(); types=collections.Counter(); desc_types=collections.Counter()
        try:
            with open(f,encoding='utf-8') as fh:
                for line in fh:
                    line=line.strip()
                    if not line: continue
                    try: r=json.loads(line)
                    except: continue
                    n+=1
                    s=r.get('specifications')
                    if s is None: types['None']+=1
                    elif isinstance(s,dict):
                        types['dict']+=1
                        for k in s: sk[k]+=1
                    elif isinstance(s,list): types['list']+=1
                    else: types[type(s).__name__]+=1
                    d=r.get('description')
                    desc_types['None' if d is None else ('str' if isinstance(d,str) else type(d).__name__)]+=1
        except Exception as e:
            print("ERR",f,e); continue
        rel=f.replace(BASE+"/","").replace("ingest_date=2026-","")
        print(f"  {rel}: n={n} spectypes={dict(types)} desc={dict(desc_types)} distinctSpeckeys={len(sk)} top5={sk.most_common(5)}")
