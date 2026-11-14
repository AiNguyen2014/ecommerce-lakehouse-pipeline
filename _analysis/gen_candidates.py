"""Generate PENDING_REVIEW candidate mappings (frozen-mapping record schema) from the
validated 3-level role_map.json seed. Nothing here is wired into the frozen v2 config:
output goes to _analysis/candidates/ as drop-in review records + a priority worklist.

Record schema matches the 67 frozen mappings (same 30 fields) with:
  - status PENDING_REVIEW / enabled false / approval_scope CANDIDATE_FROM_ROLE_MAP_SEED
  - evidence_tier candidate_seed (frozen records use verified_local)
  - review_guard reused from a frozen mapping when the attribute already has one,
    otherwise a conservative seed guard (printed-unit / bounded / enum only; no inference)
  - observed_* counts and representative_evidence computed from the actual snapshot files
  - product_subtypes resolved from the category table below; empty intersection with the
    dictionary's applicable_subcategories -> SUBTYPE_INCOMPATIBLE (kept for review, inert)
"""
import hashlib
import json
import re
from collections import Counter, defaultdict
from decimal import Decimal
from pathlib import Path

REPO = Path('D:/lakehouse-pipelines')
V2 = REPO / '.worktrees/silver-semantic-vnext/silver-pilot/silver/v2'
ROOT = REPO / 'data/processed'
OUT = REPO / '_analysis/candidates'

CFG = json.load(open(V2 / 'config/silver_release_candidate.json', encoding='utf-8'))
RM = json.load(open(REPO / '_analysis/role_map.json', encoding='utf-8'))
SNAP = {s['path']: s for s in CFG['snapshot']}
DICT = {a['attribute_id']: a for a in CFG['dictionary']['attributes']}

# --- guard templates -----------------------------------------------------------
# (operation, pattern, unit, guard_id, boundary_note)
DECP = r'(?P<number>[1-9][0-9]*(?:\.[0-9]{1,6})?)'
FROZEN_GUARDS = {}  # attribute -> (op, pattern, unit, id) taken from the 67 frozen mappings
for m in CFG['mappings']:
    g = json.loads(m['review_guard'])
    FROZEN_GUARDS.setdefault(m['canonical_attribute_id'], (g['operation'], g.get('pattern'), g.get('unit'), g.get('id')))

SEED = {
    'cpu.model':            ('trim_text_preserve_claim', r'(?P<text>[^\r\n<>:]{1,80})', None, 'seed_cpu_model_literal',
                             'Literal processor model; multi-value/colon strings stay raw'),
    'cpu.manufacturer':     ('uppercase_text', r'(?P<text>Intel|AMD|Apple|Qualcomm|MediaTek)', None, 'seed_cpu_manufacturer_enum',
                             'Printed CPU vendor only, not product OEM'),
    'cpu.base_frequency_ghz': ('exact_decimal', DECP + r'\s*GHz', 'GHz', 'seed_cpu_base_ghz',
                             'Explicit GHz with base-role label; turbo/boost strings do not fullmatch'),
    'cpu.max_frequency_ghz': ('exact_decimal', DECP + r'\s*GHz', 'GHz', 'seed_cpu_max_ghz',
                             'Explicit GHz; must carry turbo/boost/max label in source text'),
    'cpu.cache_capacity':   ('exact_decimal', DECP + r'\s*MB', 'MB', 'seed_cpu_cache_mb',
                             'Explicit MB printed; no inferred cache size'),
    'cpu.socket':           ('trim_text_preserve_claim', r'(?P<text>[A-Za-z0-9 .]{1,40})', None, 'seed_cpu_socket_literal',
                             'Printed socket designation only'),
    'memory.installed_capacity_gb': ('exact_decimal', DECP + r'\s*GB', 'GB', 'seed_ram_installed_gb',
                             'Printed GB; no sum of alternatives or kit multiplication'),
    'memory.module_count':  ('exact_integer', r'(?P<number>[1-9][0-9]*)\s*(?:modules?|khe|slot|slots|dimms?)?', 'count', 'seed_ram_module_count',
                             'Explicit module count printed'),
    'memory.slot_count':    ('exact_integer', r'(?P<number>[1-9][0-9]*)\s*(?:slots?|khe|khe cắm|khe cắm ram|dimms?)?', 'count', 'seed_memory_slot_count',
                             'Explicit slot count printed'),
    'memory.supported_maximum': ('exact_decimal', DECP + r'\s*GB', 'GB', 'seed_ram_supported_max_gb',
                             'Supported maximum, distinct from installed capacity'),
    'memory.data_rate_mt_s': ('exact_decimal', r'(?P<number>[1-9][0-9]{2,6})\s*(?:MT/s|MT\s*/\s*s)', 'MT/s', 'seed_mem_data_rate',
                             'Explicit transfer rate with printed MT/s'),
    'memory.frequency_mhz': ('exact_decimal', DECP + r'\s*MHz', 'MHz', 'seed_mem_clock_mhz',
                             'Explicit clock frequency; no inferred transfer rate'),
    'memory.ram_configuration': ('trim_text_preserve_claim', r'(?P<text>[^\r\n<>]{1,80})', None, 'seed_ram_config_literal',
                             'Literal RAM configuration text, qualifiers preserved'),
    'storage.capacity_gb':  ('exact_decimal', DECP + r'\s*GB', 'GB', 'seed_storage_capacity_gb',
                             'Printed GB of one identified device; TB values are NOT converted'),
    'storage.device_type':  ('uppercase_text', r'(?P<text>SSD|HDD|M\.?2|M\.?2\s?V)', None, 'seed_storage_type_enum',
                             'Printed device type only'),
    'storage.protocol':     ('uppercase_text', r'(?P<text>NVMe|SATA(?:\s?III)?|PCIe\s?\d(?:\.\d)?|SAS|USB)', None, 'seed_storage_protocol_enum',
                             'Printed command/interface protocol'),
    'storage.sequential_read': ('exact_decimal', r'(?P<number>[1-9][0-9]{2,4})\s*(?:MB/s|MB\s*/\s*s)', 'MB/s', 'seed_seq_read_mbs',
                             'Printed MB/s; GB/s values are not converted'),
    'storage.sequential_write': ('exact_decimal', r'(?P<number>[1-9][0-9]{2,4})\s*(?:MB/s|MB\s*/\s*s)', 'MB/s', 'seed_seq_write_mbs',
                             'Printed MB/s; GB/s values are not converted'),
    'storage.endurance':    ('exact_decimal', r'(?P<number>[1-9][0-9]*(?:\.[0-9]{1,6})?)\s*(?:TBW|TB\s?W)', 'TBW', 'seed_endurance_tbw',
                             'Printed TBW endurance'),
    'gpu.model':            ('trim_text_preserve_claim', r'(?P<text>[^\r\n<>:]{1,80})', None, 'seed_gpu_model_literal',
                             'Literal GPU model; shared/onboard qualifiers stay raw'),
    'gpu.vram_capacity':    ('exact_decimal', DECP + r'\s*GB', 'GB', 'seed_vram_gb',
                             'Printed VRAM GB of the sold GPU; shared-memory strings stay raw'),
    'display.size_inches':  FROZEN_GUARDS.get('display.size', ('exact_decimal', DECP + r'\s*(?:inch|inches|")', 'inch', 'frozen_display_diagonal_inch')),
    'display.refresh_rate_hz': FROZEN_GUARDS.get('display.refresh', ('exact_decimal', DECP + r'\s*Hz', 'Hz', 'frozen_display_refresh_hz')),
    'power.psu_rating':     ('trim_text_preserve_claim', r'(?P<text>\d+\s*(?:W|Watts?))', None, 'seed_psu_watt_literal',
                             'Printed PSU wattage only; no efficiency inference'),
    'display.brightness':   ('exact_decimal', DECP + r'\s*(?:nits?|cd/m²|cd\s*/\s*m2)', 'cd/m2', 'seed_brightness_nits',
                             'Explicit nits/cd/m2 printed'),
    'display.response_time': ('exact_decimal', DECP + r'\s*ms', 'ms', 'seed_response_ms',
                             'Explicit ms printed'),
    'display.aspect_ratio': ('trim_text_preserve_claim', r'(?P<text>\d{1,2}(?:\.\d)?[:/]\d{1,2}(?:\.\d)?)', None, 'seed_aspect_ratio',
                             'Printed numeric ratio only (16:9, 3/2)'),
    'display.color_gamut':  ('trim_text_preserve_claim', r'(?P<text>[^\r\n<>]{1,60})', None, 'seed_color_gamut_literal',
                             'Named gamut text; coverage-vs-volume distinction stays unresolved'),
    'battery.capacity_wh':  ('exact_decimal', DECP + r'\s*(?:Wh|Watt.?hours?)', 'Wh', 'seed_battery_wh',
                             'Printed Wh; % charge and fast-charge claims stay raw'),
    'physical.weight':      ('exact_decimal', DECP + r'\s*(?:kg|KG|Kg)', 'kg', 'seed_weight_kg',
                             'Printed kg only; gram values are NOT converted to kg'),
    'physical.dimensions':  ('trim_text_preserve_claim',
                             r'(?P<text>\d+(?:\.\d+)?\s*(?:x|×)\s*\d+(?:\.\d+)?(?:\s*(?:x|×)\s*\d+(?:\.\d+)?)?)\s*mm', None, 'seed_dimensions_mm',
                             'Printed mm triple/pair only'),
    'connectivity.wireless': ('trim_text_preserve_claim', r'(?P<text>[^\r\n<>]{1,120})', None, 'seed_wireless_literal',
                             'Printed wireless technologies, qualifiers preserved'),
    'connectivity.interfaces': ('trim_text_preserve_claim', r'(?P<text>[^\r\n<>]{1,200})', None, 'seed_interfaces_literal',
                             'Printed port/interface list, qualifiers preserved'),
    'network.lan_speed':    ('trim_text_preserve_claim', r'(?P<text>10/100/1000?[^,;<\r\n]{0,20}|2\.5G?bE?|Gigabit)', None, 'seed_lan_speed',
                             'Printed LAN speed class'),
    'network.wifi_bands':   ('trim_text_preserve_claim', r'(?P<text>(?:802\.11\s*)?[AGNBI]{1,2}(?:\s?\/\s?(?:802\.11\s*)?[AGNBI]{1,2})*|Wi-?Fi\s?[456](?:\s?\/\s?Wi-?Fi\s?[456](?:\s?\/\s?Wi-?Fi\s?[6]))?)', None, 'seed_wifi_bands',
                             'Printed Wi-Fi band/class; no inference'),
    'mouse.sensor_dpi':     ('exact_decimal', r'(?P<number>[1-9][0-9]{2,6})\s*(?:DPI|CPI|dots?\s*per\s*inch)', 'dpi', 'seed_sensor_dpi',
                             'Printed DPI/CPI only; bare numbers stay raw'),
    'motherboard.chipset':  ('trim_text_preserve_claim', r'(?P<text>[^\r\n<>:]{1,60})', None, 'seed_chipset_literal',
                             'Printed chipset name'),
    'power.input_voltage':  ('trim_text_preserve_claim', r'(?P<text>\d+(?:\.\d+)?\s*V(?:olts?)?)', None, 'seed_input_voltage',
                             'Printed input voltage'),
    'power.efficiency_claim': ('trim_text_preserve_claim',
                             r'(?P<text>80\s*PLUS\s*(?:WHITE|BRONZE|SILVER|GOLD|PLATINUM|TITANIUM)|ATX\s?3\.\d|EPS\s?12V)', None, 'seed_psu_efficiency',
                             'Printed 80 PLUS / ATX rating class only'),
    'printer.print_speed':  ('exact_decimal', DECP + r'\s*(?:ppm|trang/phút|trang\s*/\s*phút|sides?/min)', 'ppm', 'seed_print_speed_ppm',
                             'Printed ppm; duplex/first-page times stay raw'),
    'product.model':        ('trim_text_preserve_claim', r'(?P<text>[^\r\n<>:]{1,80})', None, 'seed_product_model_literal',
                             'Printed model designation, not marketing name'),
    'software.operating_system': ('trim_text_preserve_claim', r'(?P<text>Windows(?:\s+(?:10|11)(?:\s+(?:Home|Pro|Home Single Language))?)?|macOS|Linux|FreeDOS)', None, 'frozen_installed_os_literal',
                             'Printed installed OS literal (frozen guard grammar); composite/unsupported OS strings stay raw'),
    'manufacturer.brand':   ('trim_text_preserve_claim', r'(?P<text>[^\r\n<>]{1,80})', None, 'frozen_brand_label_corroborated',
                             'Manufacturer label corroborated by product.brand (frozen guard with additional_guard)'),
}

# --- category -> product subtype resolution (candidate scope) -----------------
CAT_SUBTYPES = {
    'laptop': ['laptops'], 'laptops': ['laptops'],
    'tablet': ['tablets'],
    'mobile_devices': ['smartphones', 'tablets'],
    'mobile_devices_and_tablets': ['smartphones', 'tablets'],
    'computer_monitors': ['monitors'], 'monitor': ['monitors'],
    'desktop_computers': ['desktop_pcs', 'all_in_one_pcs', 'mini_pcs', 'workstations'],
    'office_computers': ['desktop_pcs', 'all_in_one_pcs', 'workstations'],
    'gaming_computers': ['desktop_pcs', 'workstations'],
    'pc': ['desktop_pcs', 'laptops', 'all_in_one_pcs', 'mini_pcs', 'workstations'],
    'components': ['cpus', 'graphics_cards', 'ram_modules', 'solid_state_drives', 'hard_disk_drives', 'motherboards', 'power_supplies', 'computer_cases', 'cpu_coolers'],
    'computer_components': ['cpus', 'graphics_cards', 'ram_modules', 'solid_state_drives', 'hard_disk_drives', 'motherboards', 'power_supplies', 'computer_cases', 'cpu_coolers'],
    'pc_components': ['cpus', 'graphics_cards', 'ram_modules', 'solid_state_drives', 'hard_disk_drives', 'motherboards', 'power_supplies', 'computer_cases', 'cpu_coolers'],
    'computer_cases': ['computer_cases'], 'cpu_coolers': ['cpu_coolers'], 'cpus': ['cpus'],
    'graphics_cards': ['graphics_cards'], 'motherboards': ['motherboards'], 'power_supplies': ['power_supplies'],
    'ram': ['ram_modules'],
    'storage_devices': ['solid_state_drives', 'hard_disk_drives', 'external_storage', 'nas_devices'],
    'networking_devices': ['routers', 'network_switches', 'access_points'],
    'office_equipment': ['printers', 'scanners', 'office_peripherals'],
    'printers': ['printers'], 'projectors': ['projectors'], 'software': ['software'],
    'audio_devices': ['headphones', 'speakers', 'microphones'],
    'camera': ['cameras'], 'cameras': ['cameras'],
    'accessories': ['computer_accessories', 'docks', 'cables'],
    'accessories_': ['computer_accessories'],
    'gaming_devices': ['gaming_devices'], 'tech_toys': ['gaming_devices'],
    'home_appliances': ['home_appliances'], 'smart_home': ['smart_home'], 'televisions': ['televisions'],
}


def guard_for(aid):
    base = {
        'qualifiers': 'No inferred qualifier; composite/range/maximum/support/approximation strings fail fullmatch',
        'requires_resolved_subtype': True, 'requires_verified_local_evidence': True,
        'match_mode': 'FULLMATCH', 'case_insensitive': True, 'trim_outer_whitespace': True,
        'value_failure': 'PRESERVE_UNMAPPED_AND_REVIEW',
        'adapter_policy': 'Require matching profiled input descriptors; future adapter/version or source-code hash must be reviewed and pinned before accepting new input snapshots'}
    g = SEED.get(aid)
    if g:
        # 5-tuples carry a note; normalize to 4-tuple core
        op, pattern, unit, gid = g[0], g[1], g[2], g[3]
    elif aid in FROZEN_GUARDS:
        op, pattern, unit, gid = FROZEN_GUARDS[aid]
    else:
        return None
    out = dict(base, **{'id': gid, 'operation': op, 'pattern': pattern, 'unit': unit})
    if aid == 'manufacturer.brand':
        out['additional_guard'] = 'source product.brand must be non-null and equal to raw value after trim/casefold'
    return out


def json_type(v):
    return {str: 'string', int: 'integer', float: 'number', bool: 'boolean',
            list: 'array', dict: 'object', type(None): 'null'}.get(type(v), 'other')


# --- build candidate surface ----------------------------------------------------
# effective (src, cat) -> {key: attr}: wildcard layer merged under category layer
def need(src, cat):
    cats_src = RM['maps'].get(src, {})
    m = {k: v for k, v in cats_src.get('*', {}).items()}
    m.update({k: v for k, v in cats_src.get(cat, {}).items()})
    return {k: v for k, v in m.items() if not str(v).startswith('UNMAPPED')}

# --- single scan over all profiled files ---------------------------------------
obs = defaultdict(lambda: {'types': Counter(), 'scalars': 0, 'nulls': 0, 'matched': 0,
                           'unmatched_nonnull': 0, 'evidence': [], 'files': set(), 'sha': None})
guard_cache = {}
skipped_files = 0


for p in sorted(ROOT.glob('*/*/*/products_*.json')):
    rel = p.relative_to(ROOT)
    src, cat = rel.parts[0], rel.parts[3][9:-5]
    needl = need(src, cat)
    if not needl:
        continue
    snap = SNAP.get('data/processed/' + '/'.join(rel.parts))
    if snap is None:
        skipped_files += 1
        continue
    sha, sv = snap['sha256'], str(snap['schema_version'])
    fid = snap['file_id']
    for key, attr in needl.items():
        g = guard_cache.setdefault((src, cat, key, attr), guard_for(attr))
        o = obs[(src, cat, key, attr, sv)]
        o['files'].add(fid)
        o['sha'] = sha
        m = re.compile(g['pattern'], re.I) if g else None
        for i, line in enumerate(open(p, encoding='utf-8'), 1):
            if not line.strip():
                continue
            rec = json.loads(line)
            spec = rec.get('specifications')
            if not isinstance(spec, dict):
                continue
            if key not in spec:
                continue
            v = spec[key]
            o['types'][json_type(v)] += 1
            if v is None:
                o['nulls'] += 1
                continue
            if isinstance(v, (str, int, float)) and not isinstance(v, bool):
                o['scalars'] += 1
                s = str(v).strip()
                ok = bool(m and m.fullmatch(s)) if attr in SEED or attr in FROZEN_GUARDS else False
                if ok:
                    o['matched'] += 1
                    if len(o['evidence']) < 3:
                        o['evidence'].append({
                            'file': str(rel).replace('\\', '/'), 'line': i,
                            'product_name_context_only': str(rec.get('product_name'))[:80],
                            'raw_value': json.dumps(v, ensure_ascii=False) if not isinstance(v, str) else '"'+v+'"',
                            'schema_version': sv, 'source_category': cat,
                            'source_sha256': sha, 'truncated': False})
                else:
                    o['unmatched_nonnull'] += 1

# --- emit candidate records -----------------------------------------------------
OUT.mkdir(parents=True, exist_ok=True)
records = []
index = []
for (src, cat, key, attr, sv), o in sorted(obs.items()):
    total = o['scalars'] + o['nulls']
    if total == 0:
        continue
    g = guard_cache.get((src, cat, key, attr))
    g = g or guard_for(attr)
    subtypes = CAT_SUBTYPES.get(cat, ['REVIEW_REQUIRED'])
    gate = sorted(set(subtypes) & set(DICT[attr].get('applicable_subcategories', [])))
    incompatible = not gate and 'REVIEW_REQUIRED' not in subtypes
    status = 'SUBTYPE_INCOMPATIBLE' if incompatible else 'PENDING_REVIEW'
    ref = hashlib.sha256('|'.join([src, cat, sv, key, attr]).encode()).hexdigest()[:16]
    rec = {
        'mapping_id': ref,
        'input_candidate_id': f'seed-{ref}',
        'source': src, 'schema_version': sv, 'source_category': cat,
        'evidence_tier': 'candidate_seed',
        'product_subtypes': json.dumps(subtypes),
        'product_subtype_required': 'true' if 'REVIEW_REQUIRED' not in subtypes else 'false',
        'raw_specification_path': f'/specifications/{key}', 'raw_key': key,
        'canonical_attribute_id': attr,
        'status': status,
        'approval_scope': 'CANDIDATE_FROM_ROLE_MAP_SEED',
        'enabled': 'false',
        'observed_types': json.dumps(dict(o['types'])),
        'observed_path_occurrences': str(total),
        'observed_scalar_occurrences': str(o['scalars']),
        'guard_matched_occurrences': str(o['matched']),
        'guard_unmatched_nonnull_occurrences': str(o['unmatched_nonnull']),
        'null_occurrences': str(o['nulls']),
        'review_guard': json.dumps(g, ensure_ascii=False),
        'canonical_unit_policy': json.dumps(DICT[attr].get('canonical_unit')),
        'semantic_boundary': DICT[attr].get('semantic_definition', ''),
        'qualifier_policy': 'Preserve qualifiers and object roles; unsupported composite claims remain raw',
        'raw_retention': 'Preserve complete raw value and original raw path in specifications.unmapped/evidence; no data deletion on REJECTED',
        'representative_evidence': json.dumps(o['evidence'], ensure_ascii=False),
        'nonmatching_evidence': '[]',
        'source_file_ids': json.dumps(sorted(o['files'])),
        'review_reasons': json.dumps([
            'Candidate generated from validated 3-level role map; profiled on the frozen snapshot; NOT yet approved',
            'Seed guard is conservative: printed units only, bounded text, no inference or conversion',
            f'Dictionary subtype gate applied: {gate if gate else "NONE"}',
        ], ensure_ascii=False),
        'integration_dependency': 'Requires reviewer approval on a new candidate namespace; does not activate the pipeline',
        'adapter_version': 'null',
        'adapter_version_status': 'NOT_CAPTURED_IN_PROFILE_SNAPSHOT',
        'profiled_input_descriptor_set_sha256': o['sha'],
        'subtype_gate': json.dumps({'requested_subtypes': subtypes, 'dictionary_applicable': DICT[attr].get('applicable_subcategories'), 'intersection': gate}),
        'candidate_provenance': {'seed': 'role_map_3level', 'generator': 'gen_candidates.py', 'guard_id': g['id'] if g else None,
                                 'guard_reused_from_frozen': attr in FROZEN_GUARDS and g is not None and g['id'] in {FROZEN_GUARDS[a][3] for a in FROZEN_GUARDS}},
    }
    records.append(rec)
    index.append({
        'source': src, 'category': cat, 'spec_key': key, 'attribute': attr,
        'schema_version': sv, 'status': status, 'mapping_id': ref,
        'observed': total, 'guard_match_pct': round(100 * o['matched'] / max(1, o['scalars']), 1),
        'subtypes': gate if gate else subtypes,
        'guard_id': g['id'] if g else None,
    })

jsonl = OUT / 'candidate_mappings.jsonl'
with open(jsonl, 'w', encoding='utf-8') as f:
    for r in records:
        f.write(json.dumps(r, ensure_ascii=False) + '\n')

# priority review queue: high volume, high match rate first
pending = [i for i in index if i['status'] == 'PENDING_REVIEW']
pending.sort(key=lambda r: -(r['observed'] * (r['guard_match_pct'] / 100)))
by_attr = Counter(i['attribute'] for i in pending)
by_src = Counter(i['source'] for i in pending)
summary = {
    'total_candidates': len(records),
    'pending_review': len(pending),
    'subtype_incompatible': sum(1 for i in index if i['status'] == 'SUBTYPE_INCOMPATIBLE'),
    'by_source': dict(by_src), 'by_attribute': dict(by_attr.most_common()),
    'note': 'All records enabled:false, status PENDING_REVIEW; drop-in schema matches the 67 frozen mappings; nothing wired into the frozen config.',
}
(OUT / 'candidate_summary.json').write_text(json.dumps(summary, ensure_ascii=False, indent=2), encoding='utf-8')

lines = ['# Candidate mapping review queue\n',
         f"_Generated by gen_candidates.py from the validated 3-level role map. {summary['total_candidates']} candidates, "
         f"{summary['pending_review']} pending review, {summary['subtype_incompatible']} subtype-incompatible. "
         'All `enabled: false` / `PENDING_REVIEW` — nothing wired into the frozen config._\n',
         '\nPriority = observed volume x guard match rate. Review top rows first.\n',
         '| # | source | category | spec key | attribute | observed | guard match% | subtypes | guard |',
         '|---|---|---|---|---|---:|---:|---|---|']
for n, i in enumerate(pending[:60], 1):
    lines.append(f"| {n} | {i['source']} | {i['category']} | `{i['spec_key']}` | `{i['attribute']}` | {i['observed']} | {i['guard_match_pct']}% | {','.join(i['subtypes'])} | {i['guard_id']} |")
lines.append(f"\nSubtype-incompatible (left inert, fix subtype scope or drop): "
             + ', '.join(f"{i['source']}/{i['category']}/{i['attribute']} ({i['observed']})" for i in index if i['status'] == 'SUBTYPE_INCOMPATIBLE')[:2000])
(OUT / 'review_queue.md').write_text('\n'.join(lines), encoding='utf-8')
json.dump(index, open(OUT / 'candidate_index.json', 'w', encoding='utf-8'), ensure_ascii=False, indent=1)
print(json.dumps(summary, ensure_ascii=False))
print('wrote', [str(x.name) for x in OUT.iterdir()])
