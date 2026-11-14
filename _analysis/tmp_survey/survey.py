import json, glob, os, collections, sys

TARGETS = {
 'cellphones': ['desktop_computers'],
 'fptshop': ['gaming_devices'],
 'hoanghamobile': ['computer_monitors'],
 'phongvu': ['pc_components'],
 'phucanh': ['networking_devices'],
 'thuancomputer': ['motherboards'],
}

def scan(src, cat):
    files = glob.glob(f'data/processed/{src}/ingest_date=*/batch=*/products_{cat}.json')
    if not files:
        # discover available categories
        cats = collections.Counter()
        for f in glob.glob(f'data/processed/{src}/ingest_date=*/batch=*/products_*.json'):
            cats[os.path.basename(f)] += 1
        return None, dict(cats)
    # take the largest file per src/cat (usually a full one)
    best = max(files, key=lambda f: os.path.getsize(f))
    out = {'file': best, 'n': 0, 'spec_types': collections.Counter(),
           'path_counts': collections.Counter(), 'path_samples': {},
           'desc_types': collections.Counter(), 'desc_has_text': 0}
    with open(best, encoding='utf-8') as f:
        for line in f:
            line = line.strip()
            if not line: continue
            try: r = json.loads(line)
            except Exception: out['n'] += 1; continue
            out['n'] += 1
            s = r.get('specifications')
            out['spec_types'][type(s).__name__] += 1
            def walk(v, path):
                if isinstance(v, dict):
                    for k, vv in v.items():
                        walk(vv, path + '/' + str(k))
                elif isinstance(v, list):
                    out['path_counts'][path + '[]'] += 1
                    if len(out['path_samples'].setdefault(path+'[]', [])) < 3: out['path_samples'][path+'[]'].append(v)
                else:
                    out['path_counts'][path] += 1
                    if len(out['path_samples'].setdefault(path, [])) < 3: out['path_samples'][path].append(v)
            if s is not None: walk({'specifications': s}, '')
            d = r.get('description')
            out['desc_types'][type(d).__name__] += 1
            if isinstance(d, str) and d.strip(): out['desc_has_text'] += 1
    return out, None

report = {}
for src, cats in TARGETS.items():
    report[src] = {}
    for cat in cats:
        out, available = scan(src, cat)
        if out is None:
            report[src][cat] = {'ERROR': f'category not found; available: {available}'}
        else:
            d = {'file': out['file'], 'n_records': out['n'],
                 'spec_types': dict(out['spec_types']),
                 'desc_types': dict(out['desc_types']),
                 'desc_with_text': out['desc_has_text'],
                 'paths': {k: {'count': out['path_counts'][k], 'samples': out['path_samples'][k]}
                           for k in sorted(out['path_counts'], key=out['path_counts'].get, reverse=True)[:60]}}
            report[src][cat] = d
    # also list all categories present for context
    allcats = collections.Counter()
    for f in glob.glob(f'data/processed/{src}/ingest_date=*/batch=*/products_*.json'):
        allcats[os.path.basename(f)] += 1
    report[src]['_all_categories_present'] = dict(allcats)

json.dump(report, open('_analysis/tmp_survey/survey_out.json','w',encoding='utf-8'), ensure_ascii=False, indent=1)
print('written')
