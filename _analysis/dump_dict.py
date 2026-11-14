import json
from pathlib import Path
c = json.load(open(Path(r'D:/lakehouse-pipelines/.worktrees/silver-semantic-vnext/silver-pilot/silver/v2/config/silver_release_candidate.json'), encoding='utf-8'))
for a in c['dictionary']['attributes']:
    aid = a['attribute_id']
    print(f"{aid}\n   unit={a['canonical_unit']} type={a['data_type']} card={str(a['cardinality'])[:40]}\n   subtypes={a['applicable_subcategories']}\n   alias={a.get('compatibility_alias_of')}")
