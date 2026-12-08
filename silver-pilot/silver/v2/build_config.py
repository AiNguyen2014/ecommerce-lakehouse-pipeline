"""Rebuild the self-contained v2 config from frozen C/D and Bronze evidence."""
import csv
import hashlib
import json
from pathlib import Path

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[2]


def compatible_yaml(path):
    return json.loads('\n'.join(l for l in path.read_text(encoding='utf8').splitlines() if not l.startswith('#')))


def build():
    mapping_dir = ROOT / 'eda/reports/silver_mapping_v1_20261027'
    profile = ROOT / 'eda/reports/bronze_full_72_20261026'
    dictionary = compatible_yaml(mapping_dir / 'attribute_dictionary_v1.yaml')
    taxonomy = compatible_yaml(mapping_dir / 'taxonomy_v1.yaml')
    with (mapping_dir / 'source_attribute_mapping_v1.csv').open(encoding='utf-8-sig', newline='') as f:
        mappings = [r for r in csv.DictReader(f) if r['status'] == 'APPROVED']
    with (profile / 'unit_inventory_72.csv').open(encoding='utf-8-sig', newline='') as f:
        units = [{k: r[k] for k in ('unit_id', 'source', 'category', 'listing_url')} for r in csv.DictReader(f)]
    inventory = json.loads((profile / 'inventory_details.json').read_text(encoding='utf8'))
    descriptors = [{k: r[k] for k in ('file_id','source','category','ingest_date','batch_id','path','sha256',
                                     'bytes','schema_version','eligibility','manifest_path','control_checks','statistics')}
                   for r in inventory]
    # Crawler-accepted categories: Ozone units that are NOT in the profiled
    # units allowlist are accepted as "stranger-known" only when their
    # source/category appears here (carrying crawler_controls, file_id None).
    # Empty by default => identical behavior to the frozen allowlist.
    crawler_categories = {}
    attrs = []
    numeric = {'cpu.base_power':'W','cpu.cores':'count','cpu.threads':'count','display.brightness':'cd/m2',
               'display.refresh':'Hz','display.response_time':'ms','display.size':'inch','memory.module_capacity':'GB',
               'memory.supported_maximum':'GB','network.port_count':'count','physical.weight':'kg',
               'power.psu_rating':'W','printer.print_speed':'ppm','storage.device_capacity':'GB',
               'storage.sequential_read':'MB/s','storage.sequential_write':'MB/s','memory.installed_capacity':'GB',
               'memory.slot_count':'count','gpu.vram_capacity':'GB','battery.capacity_wh':'Wh',
               'cpu.cache_capacity':'MB','mouse.sensor_dpi':'dpi'}
    aliases = {'display.size':'display.size_inches','display.refresh':'display.refresh_rate_hz',
               'memory.installed_capacity':'memory.installed_capacity_gb',
               'memory.module_capacity':'memory.capacity_per_module_gb','storage.device_capacity':'storage.capacity_gb'}
    required = ['attribute_id','semantic_definition','data_type','canonical_unit','applicable_subcategories',
                'value_shape','qualifier_policy','cardinality','source_mapping_policy','normalization_rule','approval_status','version']
    for a in dictionary['attributes']:
        aid = a['id']
        attrs.append(dict(zip(required, [aid, a['definition'], 'decimal' if aid in numeric else 'string',
            numeric.get(aid), a['applicable_product_subtypes'], 'atomic typed value; composite legacy claims retained as evidence',
            a['qualifier_policy'], 'many, with explicit relationship_id; no implicit aggregation',
            'EXACT_SOURCE_SCHEMA_CATEGORY_SUBTYPE_PATH_AND_VALUE_GUARD_REQUIRED',
            'compatibility_alias' if aid in aliases else 'guarded_parser_or_preserve_unmapped',
            'APPROVED_DESIGN_ID_NOT_ALIAS_APPROVAL', '2.0.0']),
            **({'compatibility_alias_of': aliases[aid]} if aid in aliases else {})))
    definitions = {
        'cpu.manufacturer': ('Explicit processor manufacturer, not product OEM', 'string', None, ['cpus','laptops','desktop_pcs','all_in_one_pcs','mini_pcs','workstations']),
        'cpu.base_frequency_ghz': ('Explicit processor base clock; never turbo', 'decimal','GHz',['cpus','laptops','desktop_pcs','mini_pcs','workstations']),
        'cpu.max_frequency_ghz': ('Explicit processor maximum clock with max qualifier', 'decimal','GHz',['cpus','laptops','desktop_pcs','mini_pcs','workstations']),
        'gpu.manufacturer': ('Explicit GPU silicon manufacturer, not board vendor', 'string',None,['graphics_cards','laptops','desktop_pcs','workstations']),
        'memory.installed_capacity_gb': ('Installed system RAM in source-claimed GB; never VRAM or supported maximum','decimal','GB',['laptops','desktop_pcs','all_in_one_pcs','mini_pcs','workstations']),
        'memory.module_count': ('Count of modules in an explicitly installed RAM kit','integer','count',['ram_modules','laptops','desktop_pcs','workstations']),
        'memory.capacity_per_module_gb': ('Capacity of each module in an explicitly identified kit/module','decimal','GB',['ram_modules','laptops','desktop_pcs','workstations']),
        'memory.data_rate_mt_s': ('Explicit memory transfer rate, not clock frequency','decimal','MT/s',['ram_modules','laptops','desktop_pcs','motherboards']),
        'memory.frequency_mhz': ('Explicit memory clock frequency; no inferred transfer rate','decimal','MHz',['ram_modules','laptops','desktop_pcs','motherboards']),
        'storage.device_type': ('Explicit SSD/HDD device type for one identified device','string',None,['solid_state_drives','hard_disk_drives','external_storage','laptops','desktop_pcs']),
        'storage.capacity_gb': ('Capacity of one identified storage device; not sum of alternatives','decimal','GB',['solid_state_drives','hard_disk_drives','external_storage','laptops','desktop_pcs','nas_devices']),
        'storage.protocol': ('Explicit storage command protocol, distinct from physical interface','string',None,['solid_state_drives','hard_disk_drives','external_storage','laptops','desktop_pcs']),
        'display.size_inches': ('Diagonal of the sold active panel, not compatible screen size or a bundled display','decimal','inch',['monitors','laptops','all_in_one_pcs','tablets','smartphones','televisions']),
        'display.resolution_width_px': ('Horizontal pixels of the same active-panel resolution','integer','pixel',['monitors','laptops','all_in_one_pcs','tablets','smartphones','televisions','projectors']),
        'display.resolution_height_px': ('Vertical pixels of the same active-panel resolution','integer','pixel',['monitors','laptops','all_in_one_pcs','tablets','smartphones','televisions','projectors']),
        'display.resolution_label': ('Literal resolution label; never used to infer a pixel pair','string',None,['monitors','laptops','tablets','televisions','projectors']),
        'display.refresh_rate_hz': ('Explicit active-panel refresh rate','decimal','Hz',['monitors','laptops','all_in_one_pcs','tablets','smartphones','televisions']),
        'display.color_gamut_standard': ('Explicit named gamut with paired coverage relationship','string',None,['monitors','laptops','all_in_one_pcs']),
        'display.color_gamut_coverage_percent': ('Explicit gamut coverage percent, paired with named standard','decimal','percent',['monitors','laptops','all_in_one_pcs']),
        'camera.megapixels': ('Explicit camera image resolution in megapixels','decimal','MP',['cameras']),
        'camera.resolution_width_px': ('Horizontal pixels of an explicit camera resolution','integer','pixel',['cameras']),
        'camera.resolution_height_px': ('Vertical pixels of an explicit camera resolution','integer','pixel',['cameras']),
        'camera.frame_rate_fps': ('Explicit camera video frame rate','integer','fps',['cameras']),
    }
    for aid, (definition, dtype, unit, subtypes) in definitions.items():
        attrs.append(dict(zip(required, [aid,definition,dtype,unit,subtypes,'one typed value with relationship_id',
            'Preserve role, qualifiers, source unit and device/variant relation; reject unsupported composites',
            'many; one value per explicitly scoped object/variant',
            'Only evidence-bound mappings may emit; dictionary inclusion never authorizes aliases',
            'exact_fullmatch_no_guessed_values','APPROVED_ATOMIC_DESIGN_NOT_ALIAS_APPROVAL','2.0.0'])))
    identity_evidence=('stable_source_item_id: 29/93334 (0.03%) missing; 16714/30825 distinct ids observed on '
                       '>1 crawl day; 23 ids (0.07%) have >1 product_url - those are quarantined by Silver '
                       'history checks, not auto-merged')
    identity_policies=[{'source':s,'marketplace':'VN','status':'VERIFIED','methods':['item_id'],
                       'evidence':identity_evidence}
                      for s in ('cellphones','fptshop','hoanghamobile','phongvu','phucanh','thuancomputer')]
    config = {'version':'2.0.0','taxonomy':taxonomy,'dictionary':{'version':'2.0.0',
              'legacy_attribute_ids':[a['id'] for a in dictionary['attributes']], 'attributes':attrs},
              'units':units,'snapshot':descriptors,'mappings':mappings,'identity_policies':identity_policies,
              'crawler_categories':crawler_categories,
              'limits':{'files':304,'total_bytes':512*1024*1024,'line_bytes':4*1024*1024,'observations':150000},
              'policy':{'unknown_category':None,'current_requires_verified_identity':True,
                        'current_requires_classification':True,'source_schema_versions':[1,2],
                        'source_adapters':'frozen-profiled-file-descriptors-only',
                        'new_alias_default':'DISABLED_UNTIL_SCOPED_EVIDENCE_REVIEW'},
              'provenance':{str(p.relative_to(ROOT)).replace('\\','/'):hashlib.sha256(p.read_bytes()).hexdigest()
                            for p in [mapping_dir/'taxonomy_v1.yaml',mapping_dir/'attribute_dictionary_v1.yaml',
                                      mapping_dir/'source_attribute_mapping_v1.csv',profile/'unit_inventory_72.csv',profile/'inventory_details.json']}}
    out = HERE/'config'; out.mkdir(exist_ok=True)
    for name, obj in [('atomic_dictionary_v2.json',config['dictionary']),('silver_v2.json',config)]:
        content=json.dumps(obj,ensure_ascii=False,indent=2)+'\n'
        target=out/name
        if target.exists() and target.read_text(encoding='utf8')!=content:
            raise FileExistsError('Version existing configuration before changing it: '+str(target))
        if not target.exists(): target.write_text(content,encoding='utf8')
    print(json.dumps({'attributes':len(attrs),'legacy_ids':54,'units':len(units),'mappings':len(mappings)}))


if __name__=='__main__': build()
