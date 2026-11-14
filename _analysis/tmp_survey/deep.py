import json, collections, sys
sys.stdout.reconfigure(encoding='utf-8')

def load(p):
    with open(p,encoding='utf-8') as f:
        return [json.loads(l) for l in f if l.strip()]

def vrepr(v):
    s=json.dumps(v,ensure_ascii=False)
    return s[:220]

# ---------- CELLPHONES ----------
p="d:/lakehouse-pipelines/data/processed/cellphones/ingest_date=2026-11-01/batch=20261101T085011Z/products_desktop_computers.json"
recs=load(p)
TECH=["laptop_cpu","laptop_ram","laptop_vga_filter","hdd_sdd","pc_lap_rap_cpu","pc_lap_rap_ram","pc_lap_rap_ssd","pc_lap_rap_nguon","pc_lap_rap_chip_set","pc_lap_rap_main","pc_lap_rap_vga","pc_lap_rap_tan_nhiet","pc_lap_rap_cong_io_mat_sau","pc_lap_rap_cong_io_mat_truoc","loai_pc","pc_lap_rap_cong_io_mat_truoc","cpu","vga","os_version","wlan","bluetooth","pc_socket","man_hinh_pc_cps","maytinhdeban_hang_san_xuat","dimensions","weight","color","key_selling_points","nhu_cau_su_dung","display_resolution","display_size","display_type","npu","included_accessories","ports_slots","laptop_loai_ram","laptop_so_khe_ram","o_cung_laptop","macbook_anh_dong_chip","macbook_anh_intelligence","laptop_special_feature","laptop_filter_tac_vu_su_dung"]
print("CELLPHONES: value-type per tech key (nulls / scalars / lists/dicts)")
for k in TECH:
    cnt=collections.Counter(); exs=[]
    for r in recs:
        s=r.get('specifications') or {}
        if k not in s: continue
        v=s[k]
        if v is None: cnt['null']+=1
        elif isinstance(v,dict): cnt['dict']+=1
        elif isinstance(v,list): cnt['list']+=1
        else: cnt[type(v).__name__]+=1
        if len(exs)<4: exs.append(v)
    print(f"  {k}: {dict(cnt)}")
    for e in exs: print(f"      ex: {vrepr(e)}")
# description content check
descs=[r['description'] for r in recs if isinstance(r.get('description'),str)]
import re
hasnum=sum(1 for d in descs if re.search(r'(GB|TB|GHz|Core|i5|i7|Core|DDR|SSD)',d))
print(f"CELLPHONES desc: {len(descs)} strings, len(min/max/avg)={min(map(len,descs))}/{max(map(len,descs))}/{sum(map(len,descs))//len(descs)}; containing tech tokens: {hasnum}")
print("desc sample:", vrepr(descs[0]) if descs else None)
# one full record
print("CELLPHONES FULL RECORD (first with dict specs):")
print(json.dumps(recs[0],ensure_ascii=False,indent=1)[:4000])

# ---------- FPTSHOP ----------
p="d:/lakehouse-pipelines/data/processed/fptshop/ingest_date=2026-11-01/batch=20261101T043726Z/products_gaming_devices.json"
recs=load(p)
print("\nFPTSHOP gaming_devices: all product names:", [r['product_name'] for r in recs])
print("desc lens:", [len(r['description']) for r in recs])
print("desc sample #0:", vrepr(recs[0]['description']))
# do other fptshop categories have better specs?
p2="d:/lakehouse-pipelines/data/processed/fptshop/ingest_date=2026-11-01/batch=20261101T043726Z/products_laptops.json"
r2=load(p2)
s=r2[0].get('specifications')
print(f"\nFPTSHOP laptops n={len(r2)}, specs type={type(s).__name__}")
print("laptops spec top keys:", list((s or {}).keys())[:40])
print("laptops spec sample:", json.dumps(s,ensure_ascii=False)[:1500] if s else None)

# ---------- PHONGVU ----------
p="d:/lakehouse-pipelines/data/processed/phongvu/ingest_date=2026-11-01/batch=20261101T043726Z/products_pc_components.json"
recs=load(p)
r=recs[0]
print("\nPHONGVU pc_components full record #0:")
print(json.dumps(r,ensure_ascii=False,indent=1)[:3500])
print("\nPHONGVU description samples:")
for i in (0,1,2):
    d=recs[i].get('description')
    print(f"  [{i}] type={type(d).__name__} len={len(d) if isinstance(d,str) else '-'}: {vrepr(d)}")
# does any record have richer specs than parent_product_id?
diffkeys=collections.Counter()
for r in recs:
    s=r.get('specifications')
    if isinstance(s,dict):
        for k in s:
            if k!='parent_product_id': diffkeys[k]+=1
print("spec keys other than parent_product_id:", dict(diffkeys))
# compare with phongvu 'components' category
p3="d:/lakehouse-pipelines/data/processed/phongvu/ingest_date=2026-11-01/batch=20261101T043726Z/products_components.json"
r3=load(p3)
print(f"\nPHONGVU 'components' n={len(r3)} specs keys:", list((r3[0].get('specifications') or {}).keys())[:30])
print("components rec0 specs:", json.dumps((r3[0].get('specifications') or {}),ensure_ascii=False)[:800])
print("components desc #0:", vrepr(r3[0].get('description')))

# ---------- HOANGHA ----------
p="d:/lakehouse-pipelines/data/processed/hoanghamobile/ingest_date=2026-11-01/batch=20261101T043726Z/products_computer_monitors.json"
recs=load(p)
print("\nHOANGHA: value-type stats for top keys + nulls anywhere + nested values")
cnts=collections.Counter(); nulls=0; nested=0
typemap=collections.defaultdict(collections.Counter)
for r in recs:
    s=r.get('specifications')
    if not s: continue
    for k,v in s.items():
        typemap[k]['null' if v is None else ('list' if isinstance(v,list) else 'dict' if isinstance(v,dict) else 'scalar')]+=1
        if v is None: nulls+=1
        if isinstance(v,(list,dict)): nested+=1
print("total null values:",nulls,"nested(list/dict) values:",nested)
nonscalar=[k for k,t in typemap.items() if t['list']+t['dict']>0][:30]
print("keys with list/dict values:", nonscalar)
d=[r['description'] for r in recs if isinstance(r.get('description'),str)]
print(f"HOANGHA desc strings n={len(d)}, len avg={sum(map(len,d))//len(d)}")
print("desc sample:", vrepr(d[0]))

# ---------- PHUCANH ----------
p="d:/lakehouse-pipelines/data/processed/phucanh/ingest_date=2026-11-01/batch=20261101T043726Z/products_networking_devices.json"
recs=load(p)
nulls=0; nested=0; typemap=collections.defaultdict(collections.Counter)
for r in recs:
    s=r.get('specifications')
    if not s: continue
    for k,v in s.items():
        typemap[k]['null' if v is None else ('list' if isinstance(v,list) else 'dict' if isinstance(v,dict) else 'scalar')]+=1
        if v is None: nulls+=1
        if isinstance(v,(list,dict)): nested+=1
print(f"\nPHUCANH total null values: {nulls}, nested: {nested}")
print("PHUCANH keys w/ list-dict:", [k for k,t in typemap.items() if t['list']+t['dict']>0][:20])
d=[r['description'] for r in recs if isinstance(r.get('description'),str)]
print(f"PHUCANH desc strings n={len(d)}, avg len={sum(map(len,d))//len(d)}")
print("desc sample:", vrepr(d[0]))

# ---------- THUAN ----------
p="d:/lakehouse-pipelines/data/processed/thuancomputer/ingest_date=2026-11-01/batch=20261101T043726Z/products_motherboards.json"
recs=load(p)
nulls=0; nested=0; typemap=collections.defaultdict(collections.Counter)
for r in recs:
    s=r.get('specifications')
    if not s: continue
    for k,v in s.items():
        typemap[k]['null' if v is None else ('list' if isinstance(v,list) else 'dict' if isinstance(v,dict) else 'scalar')]+=1
        if v is None: nulls+=1
        if isinstance(v,(list,dict)): nested+=1
print(f"\nTHUAN total null values: {nulls}, nested: {nested}")
print("THUAN keys w/ list-dict:", [k for k,t in typemap.items() if t['list']+t['dict']>0][:20])
d=[r['description'] for r in recs if isinstance(r.get('description'),str)]
print(f"THUAN desc strings n={len(d)}, avg len={sum(map(len,d))//len(d)}")
print("desc sample:", vrepr(d[0]))
