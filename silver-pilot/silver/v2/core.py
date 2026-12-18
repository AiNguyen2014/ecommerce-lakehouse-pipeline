"""Pure, exact, source-scoped transformations shared by host and Spark workers."""
from __future__ import annotations

import hashlib
import json
import re
import unicodedata
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation, localcontext
from pathlib import Path
from urllib.parse import urlsplit

from normalizers.common.value_parser import clean_description

VERSION = 'atomic-silver-v2.0.0'
FIELDS = ('source marketplace category item_id brand sku product_name original_price discount_percent '
          'price currency condition stock_quantity specifications description rating review_count '
          'is_pre_order buying_options image_url product_url crawler_at').split()
MISSING = object()


def json_text(value):
    if isinstance(value, Decimal):
        if not value.is_finite(): raise ValueError('json:nonfinite')
        return str(value)
    if isinstance(value, datetime):
        return json.dumps(value.isoformat(timespec='microseconds'))
    if isinstance(value, dict):
        return '{'+','.join(json.dumps(k,ensure_ascii=False)+':'+json_text(v) for k,v in value.items())+'}'
    if isinstance(value, (list,tuple)):
        return '['+','.join(json_text(v) for v in value)+']'
    return json.dumps(value,ensure_ascii=False,allow_nan=False,separators=(',',':'))


def strict_json(text):
    def pairs(items):
        result={}
        for k,v in items:
            if k in result: raise ValueError('json:duplicate_key')
            result[k]=v
        return result
    def reject(_): raise ValueError('json:nonfinite')
    value=json.loads(text,parse_float=Decimal,object_pairs_hook=pairs,parse_constant=reject)
    json_text(value).encode('utf8')  # Reject unpaired surrogate codepoints too.
    return value


def hash_value(value):
    def typed(v):
        if isinstance(v,dict): return ['object',[[k,typed(x)] for k,x in sorted(v.items())]]
        if isinstance(v,(list,tuple)): return ['array',[typed(x) for x in v]]
        if type(v) is int or isinstance(v,Decimal):
            d=Decimal(v)
            if not d.is_finite(): raise ValueError('hash:nonfinite')
            sign,digits,exponent=d.as_tuple(); digits=list(digits)
            while len(digits)>1 and digits[-1]==0:
                digits.pop(); exponent+=1
            return ['number',[sign,digits,exponent] if d else [0,[0],0]]
        if isinstance(v,datetime): return ['datetime',v.isoformat()]
        return [type(v).__name__,v]
    return hashlib.sha256(json_text(typed(value)).encode('utf8')).hexdigest()


def load_config(path=None):
    path=Path(path) if path else Path(__file__).parent/'config/silver_v2.json'
    config=json.loads(path.read_text(encoding='utf8'))
    validate_config(config)
    return config


def validate_config(c):
    def require(ok,why):
        if not ok: raise ValueError('config:'+why)
    require(c['version']=='2.0.0','version')
    parents=c['taxonomy']['main_categories']
    ids=[s['id'] for p in parents for s in p['subcategories']]
    require(len(parents)==9 and len(ids)==len(set(ids))==43 and 'storage_drives' not in ids,'taxonomy_9_43')
    require({r['target_subcategory'] for r in c['taxonomy']['classification_rules']}==set(ids),'taxonomy_rules')
    attrs=c['dictionary']['attributes']; aids=[a['attribute_id'] for a in attrs]
    require(len(aids)==len(set(aids)),'attribute_duplicates')
    require(len(c['dictionary']['legacy_attribute_ids'])==54 and set(c['dictionary']['legacy_attribute_ids'])<=set(aids),'legacy_54')
    fields={'attribute_id','semantic_definition','data_type','canonical_unit','applicable_subcategories','value_shape',
            'qualifier_policy','cardinality','source_mapping_policy','normalization_rule','approval_status','version'}
    for a in attrs:
        require(fields<=set(a),'attribute_fields')
        require(set(a['applicable_subcategories'])<=set(ids),'attribute_subtype')
        require(a.get('compatibility_alias_of',a['attribute_id']) in aids,'alias_target')
    require(len(c['units'])==len({(u['source'],u['category']) for u in c['units']})==72,'units_72')
    require(len({u['source'] for u in c['units']})==6,'suppliers_6')
    inventory={r['file_id']:r for r in c['snapshot']}
    require(len(inventory)==len(c['snapshot']) and len(inventory)<=c['limits']['files'],'snapshot')
    require(len(c['mappings'])==67,'mapping_count')
    for m in c['mappings']:
        require(m['status']=='APPROVED' and m['approval_scope']=='CONDITIONAL_GUARDED_VALUES_ON_PROFILED_SNAPSHOT','conditional_scope')
        require(m['canonical_attribute_id'] in aids and set(json.loads(m['product_subtypes']))<=set(ids),'mapping_target')
        descriptor=[]
        for i in sorted(json.loads(m['source_file_ids'])):
            d=inventory[i]
            require((d['source'],d['category'],str(d['schema_version']),d['eligibility'])==
                    (m['source'],m['source_category'],m['schema_version'],'verified_local'),'mapping_source_scope')
            descriptor.append({k:d[k] for k in ('path','sha256','schema_version')})
        require(hashlib.sha256(json.dumps(descriptor,sort_keys=True,separators=(',',':')).encode()).hexdigest()==m['profiled_input_descriptor_set_sha256'],'mapping_descriptor_pin')
        g=json.loads(m['review_guard'])
        require(g['match_mode']=='FULLMATCH' and g['requires_verified_local_evidence'] and g['requires_resolved_subtype'],'mapping_guard')
        re.compile(g['pattern'],re.I)
        if 'additional_guard' in g:
            require(g['id']=='manufacturer_label_corroborated_by_brand' and g['additional_guard']==
                    'source product.brand must be non-null and equal to raw value after trim/casefold','unknown_guard')
    binding_ids=set()
    for b in c.get('atomic_bindings_v2',[]):
        require(b['binding_id'] not in binding_ids,'duplicate_atomic_binding'); binding_ids.add(b['binding_id'])
        if b.get('status')!='APPROVED' or not b.get('enabled'): continue
        require(bool(b.get('reviewer')) and bool(b.get('review_evidence')),'atomic_binding_review_required')
        require(bool(b['file_ids']) and bool(b['product_subtypes']) and set(b['product_subtypes'])<=set(ids),'atomic_binding_scope')
        require(b['raw_path'].startswith('/specifications/'),'atomic_binding_path')
        for fid in b['file_ids']:
            d=inventory[fid]
            require((d['source'],d['category'],str(d['schema_version']),d['eligibility'])==
                    (b['source'],b['source_category'],str(b['schema_version']),'verified_local'),'atomic_binding_descriptor')
        if b['source']=='fptshop': require(b.get('product_section_provenance_verified') is True,'FPT_product_section_evidence_required')


def pointer(obj,path):
    if path=='': return obj
    if not path.startswith('/'): raise ValueError('path:json_pointer_required')
    for p in path[1:].split('/'):
        if re.search(r'~(?![01])',p): raise ValueError('path:invalid_escape')
        p=p.replace('~1','/').replace('~0','~')
        if isinstance(obj,dict): obj=obj.get(p,MISSING)
        elif isinstance(obj,list) and re.fullmatch(r'0|[1-9][0-9]*',p): obj=obj[int(p)] if int(p)<len(obj) else MISSING
        else: return MISSING
        if obj is MISSING: return MISSING
    return obj


def norm(value): return unicodedata.normalize('NFC',value).strip().casefold()


def leaves(value,path='',depth=0):
    if depth>12: return
    if isinstance(value,dict):
        for k,v in value.items():
            p=path+'/'+k.replace('~','~0').replace('/','~1')
            if isinstance(v,dict): yield from leaves(v,p,depth+1)
            elif not isinstance(v,list): yield k,v,p


ACCESSORIES=r'(?:monitor arm|laptop bag|giá treo|tay treo|arm màn hình|túi laptop|túi đựng|balo|ba lô|ốp lưng|miếng dán|sạc |charger|cáp |cable|enclosure|caddy|hộp ổ cứng|đế tản nhiệt)'
COMPATIBILITY=r'\b(?:compatible|compatibility|for|dành cho|tương thích|hỗ trợ)\b'
WHOLE_PC=r'^(?:máy tính|pc\b|mini pc|laptop|notebook|macbook|workstation)'
DEVICE_IDS={'laptops','desktop_pcs','all_in_one_pcs','mini_pcs','workstations','monitors','smartphones','tablets','solid_state_drives','hard_disk_drives'}
COMPONENTS={'cpus','graphics_cards','ram_modules','motherboards','power_supplies','solid_state_drives','hard_disk_drives','cpu_coolers','computer_cases'}


def classify(raw,config):
    name=raw.get('product_name')
    if not isinstance(name,str) or not name.strip(): return {'subcategory':None,'reason':'MISSING_NAME','evidence':[]}
    original_name=name
    name=norm(name)
    candidates=[]; evidence=[]
    for rule in config['taxonomy']['classification_rules']:
        sid=rule['target_subcategory']
        signals=[(p,re.search(r'(?<!\w)'+re.escape(norm(p))+r'(?!\w)',name)) for p in rule['product_name_any']]
        signals=[(p,m) for p,m in signals if m]
        if not signals: continue
        if sid in DEVICE_IDS and re.search(ACCESSORIES,name): continue
        if sid in COMPONENTS and re.search(WHOLE_PC,name): continue
        if sid=='cpus' and re.search(r'cooler|tản nhiệt',name): continue
        if sid=='monitors' and re.search(WHOLE_PC,name): continue  # Bundled monitor is not the sold PC's class.
        if sid=='smartphones' and re.search(r'điện thoại bàn|điện thoại cố định',name): continue
        if all(re.search(COMPATIBILITY,name[:m.start()]) for _,m in signals): continue
        keys={norm(k) for k in rule['independent_spec_key_candidates']}
        hits=[]
        for key,value,path in leaves(raw.get('specifications')):
            if norm(key) not in keys or re.search(r'parent_product_id|seo|cross.?sell|filter|related|hỗ trợ|tương thích|supported|compatible',norm(path)): continue
            if value is None or isinstance(value,bool) or not isinstance(value,(str,int,Decimal)): continue
            text=str(value).strip()
            if not text or norm(text) in {'-','n/a','null','none','đang cập nhật'} or '<' in text or re.search(COMPATIBILITY,norm(text)): continue
            hits.append({'path':'/specifications'+path,'raw_value_json':json_text(value)})
        if hits:
            candidates.append(sid); evidence.append({'subcategory':sid,'signals':[s for s,_ in signals],'specifications':hits})
    if len(candidates)==1:
        return {'subcategory':candidates[0],'reason':'CORROBORATED_PRODUCT_ROLE','evidence':evidence}
    # Source/category is reliable provenance even when the product name has no
    # independent leaf. Use it only as a provisional taxonomy hint; never let
    # an unknown subtype invalidate the observation or discard raw specs.
    source_category = norm(raw.get('category') or '')
    fallback = {
        'laptop': 'laptops', 'laptops': 'laptops',
        'pc': 'desktop_pcs', 'desktop_computers': 'desktop_pcs',
        'components': 'computer_components',
        'mobile_devices': 'smartphones',
        # This source category mixes phones, tablets, and accessories; keep it
        # unresolved unless the product name/spec evidence identifies a subtype.
        'storage_devices': 'solid_state_drives',
    }.get(source_category)
    known = {r['target_subcategory'] for r in config['taxonomy']['classification_rules']}
    if fallback in known:
        return {'subcategory':fallback,'reason':'SOURCE_CATEGORY_PROVISIONAL','evidence':[
            {'subcategory':fallback,'source_category':raw.get('category'),
             'product_name':original_name,'provisional':True}]}
    return {'subcategory':None,'reason':'MULTIPLE_ROLES' if candidates else 'INSUFFICIENT_EVIDENCE','evidence':evidence}


def parse_atomic(kind,raw,context):
    """Fullmatch grammars. Context must come from an evidence-bound source rule."""
    if not isinstance(raw,str) or len(raw)>512: raise ValueError('parser:bounded_string_claim_required')
    value=raw.strip(); result={}
    def match(pattern):
        m=re.fullmatch(pattern,value,re.I)
        if not m: raise ValueError('parser:ambiguous_or_unsupported_claim')
        return m
    if kind=='installed_memory':
        if not context.get('installed_kit_verified'): raise ValueError('parser:installed_semantics_required')
        m=match(r'(?:(?P<count>[1-9][0-9]*)\s*[x×]\s*)?(?P<capacity>[1-9][0-9]*(?:\.[0-9]+)?)\s*GB(?:\s+(?P<technology>DDR3L?|DDR4|DDR5|LPDDR4X?|LPDDR5X?))?')
        capacity=Decimal(m['capacity']); count=int(m['count']) if m['count'] else None
        with localcontext() as ctx:
            ctx.prec=len(capacity.as_tuple().digits)+len(str(count or 1))+2
            installed=capacity*(count or 1)
        result['memory.installed_capacity_gb']=(installed,'GB')
        if count is not None:
            result['memory.module_count']=(count,'count'); result['memory.capacity_per_module_gb']=(capacity,'GB')
        if m['technology']: result['memory.technology']=(m['technology'].upper(),None)
    elif kind=='storage_device':
        if not context.get('same_device_verified'): raise ValueError('parser:device_relationship_required')
        m=match(r'(?P<capacity>[1-9][0-9]*(?:\.[0-9]+)?)\s*GB\s+(?:(?P<protocol>NVMe|SATA)\s+)?(?P<type>SSD|HDD)')
        result={'storage.capacity_gb':(Decimal(m['capacity']),'GB'),'storage.device_type':(m['type'].upper(),None)}
        if m['protocol']: result['storage.protocol']=('NVMe' if m['protocol'].lower()=='nvme' else 'SATA',None)
    elif kind=='resolution':
        m=match(r'(?P<width>[1-9][0-9]{2,4})\s*[x×]\s*(?P<height>[1-9][0-9]{2,4})(?:\s*(?:pixels?|px))?')
        result={'display.resolution_width_px':(int(m['width']),'pixel'),'display.resolution_height_px':(int(m['height']),'pixel')}
    elif kind=='camera_resolution':
        m=match(r'(?P<width>[1-9][0-9]{2,5})\s*[x×]\s*(?P<height>[1-9][0-9]{2,5})(?:\s*(?:pixels?|px))?')
        result={'camera.resolution_width_px':(int(m['width']),'pixel'),'camera.resolution_height_px':(int(m['height']),'pixel')}
    elif kind=='camera_megapixels':
        m=match(r'(?P<mp>[0-9]+(?:\.[0-9]+)?)\s*(?:MP|megapixels?)')
        result={'camera.megapixels':(Decimal(m['mp']),'MP')}
    elif kind=='camera_frame_rate':
        m=match(r'(?P<fps>[1-9][0-9]{0,2})\s*(?:FPS|khung hình/giây)')
        result={'camera.frame_rate_fps':(int(m['fps']),'fps')}
    elif kind=='memory_rate':
        m=match(r'(?P<rate>[1-9][0-9]*(?:\.[0-9]+)?)\s*(?P<unit>MHz|MT/s)')
        unit='MHz' if m['unit'].lower()=='mhz' else 'MT/s'
        if context.get('target_unit',unit)!=unit: raise ValueError('parser:no_clock_transfer_rate_inference')
        result[('memory.frequency_mhz' if unit=='MHz' else 'memory.data_rate_mt_s')]=(Decimal(m['rate']),unit)
    elif kind in ('cpu_claim','gpu_claim'):
        domain=kind.split('_')[0]
        m=match(r'(?P<manufacturer>Intel|AMD|Apple|Qualcomm|NVIDIA)\s+(?P<model>[A-Za-z0-9][A-Za-z0-9 .+()_-]{1,100})')
        if re.search(r'\b(?:cores|threads|ghz|mhz|cache|up to|maximum)\b',m['model'],re.I):
            raise ValueError('parser:composite_model_claim')
        result={domain+'.manufacturer':(m['manufacturer'],None),domain+'.model':(m['model'],None)}
    elif kind=='cpu_frequency':
        if context.get('role') not in ('base','max'): raise ValueError('parser:frequency_role_required')
        m=match(r'(?P<rate>[0-9]+(?:\.[0-9]+)?)\s*GHz')
        result['cpu.'+context['role']+'_frequency_ghz']=(Decimal(m['rate']),'GHz')
    elif kind=='color_gamut':
        if context.get('coverage_semantics_verified') is not True:
            raise ValueError('parser:gamut_coverage_vs_volume_unverified')
        m=match(r'(?P<coverage>[0-9]+(?:\.[0-9]+)?)\s*%\s*(?P<standard>sRGB|DCI-P3|Adobe RGB|NTSC)')
        if Decimal(m['coverage'])>100: raise ValueError('parser:coverage_cannot_be_gamut_volume')
        result={'display.color_gamut_standard':(m['standard'],None),'display.color_gamut_coverage_percent':(Decimal(m['coverage']),'percent')}
    elif kind=='gpu_classification':
        m=match(r'integrated|discrete|tích hợp|rời')
        result={'gpu.classification':('integrated' if norm(m[0]) in ('integrated','tích hợp') else 'discrete',None)}
    elif kind=='typed_scalar':
        if context.get('role_verified') is not True: raise ValueError('parser:technical_role_required')
        aid=context['attribute_id']; unit=context.get('unit'); dtype=context['data_type']
        if dtype in ('integer','decimal'):
            grammar=r'(?P<number>[0-9]+)' if dtype=='integer' else r'(?P<number>[0-9]+(?:\.[0-9]+)?)'
            m=match(grammar+(r'\s*'+re.escape(unit) if unit else ''))
            result={aid:((int(m['number']) if dtype=='integer' else Decimal(m['number'])),unit)}
        elif dtype in ('boolean','string'):
            allowed=context.get('allowed_values',{})
            options={norm(k):v for k,v in allowed.items()}
            if norm(value) not in options: raise ValueError('parser:literal_enum_required')
            parsed=options[norm(value)]
            if dtype=='boolean' and type(parsed) is not bool: raise ValueError('parser:boolean_literal_required')
            if dtype=='string' and not isinstance(parsed,str): raise ValueError('parser:string_literal_required')
            result={aid:(parsed,unit)}
        else: raise ValueError('parser:unsupported_scalar_type')
    else: raise ValueError('parser:unbound_or_unknown_grammar')
    return result


def identity(raw,policies):
    for policy in policies:
        if (policy.get('status')!='VERIFIED' or not policy.get('evidence') or
            (raw.get('source'),raw.get('marketplace'))!=(policy.get('source'),policy.get('marketplace'))): continue
        for method in ('item_id','product_url','sku'):
            value=raw.get(method)
            if method=='product_url': value=normalized_url(value)
            if method in policy['methods'] and value is not None and str(value).strip():
                return {'status':'VERIFIED','listing_id':hash_value([raw['source'],raw['marketplace'],method,value]),
                        'method':method,'evidence':policy['evidence']}
    return {'status':'REVIEW','listing_id':None,'method':None,'evidence':'IDENTIFIER_STABILITY_AND_UNIQUENESS_UNVERIFIED'}


def normalized_url(value):
    if not isinstance(value,str) or not value or value!=value.strip(): return None
    try:
        p=urlsplit(value); p.port
        if p.scheme.lower() not in ('http','https') or not p.hostname or p.username or p.password: return None
        return p._replace(scheme=p.scheme.lower(),netloc=p.netloc.lower(),fragment='').geturl()
    except ValueError: return None


def fixed_decimal(raw,key,precision,scale,upper=None):
    value=raw[key]
    if value is None: return None
    if key=='discount_percent' and isinstance(value,str) and re.fullmatch(r'[0-9]+(?:\.[0-9]+)?%',value.strip()):
        value=Decimal(value.strip()[:-1])
    if type(value) not in (int,Decimal): raise ValueError(key+':invalid_numeric_type')
    value=Decimal(value)
    if not value.is_finite() or value<0 or value>=Decimal(10)**(precision-scale) or (upper is not None and value>upper):
        raise ValueError(key+':out_of_range')
    with localcontext() as ctx:
        ctx.prec=50
        try: exact=value.quantize(Decimal(1).scaleb(-scale))
        except InvalidOperation as exc: raise ValueError(key+':precision') from exc
    if exact!=value: raise ValueError(key+':scale_no_rounding')
    return exact


def original_unit(raw,canonical):
    """Retain a printed source token; an implied unit is not a printed unit."""
    if not isinstance(raw,str) or canonical is None: return None
    patterns={'inch':r'(inches|inch|")\s*$',
              'pixel':r'(pixels?|px)\s*$',
              'count':r'(cores?|threads?|nhân|lõi|luồng)\s*$'}
    pattern=patterns.get(canonical,r'(?<![A-Za-z])('+re.escape(canonical)+r')(?![A-Za-z])')
    match=re.search(pattern,raw,re.I)
    return match[1] if match else None


def attribute_values(specifications,attribute_id,config):
    """Compatibility read: retained v1 IDs resolve without duplicate stored values.

    The old resolution claim is reconstructed only from an explicit same-claim
    width/height pair. This does not infer dimensions from marketing labels.
    """
    definitions={a['attribute_id']:a for a in config['dictionary']['attributes']}
    definition=definitions[attribute_id]  # Unknown IDs are not silently accepted.
    attributes=(specifications or {}).get('attributes',{})
    if attribute_id in attributes: return attributes[attribute_id]
    if 'compatibility_alias_of' in definition:
        return attributes.get(definition['compatibility_alias_of'],[])
    if attribute_id!='display.resolution': return []
    heights={}
    for value in attributes.get('display.resolution_height_px',[]):
        heights.setdefault(value.get('relationship_id'),[]).append(value)
    result=[]
    for width in attributes.get('display.resolution_width_px',[]):
        relation=width.get('relationship_id'); candidates=heights.get(relation,[])
        if not relation or len(candidates)!=1: continue
        height=candidates[0]
        if any(width.get(k)!=height.get(k) for k in ('raw_path','raw_value','qualifier','input_sha256','observation_id')): continue
        w,h=width.get('number_value'),height.get('number_value')
        if w is None or h is None or w!=int(w) or h!=int(h): continue
        result.append(dict(width,text_value=f'{int(w)}x{int(h)}',number_value=None))
    return result


def atomic_value(aid,value,unit,path,raw,mapping,descriptor,observation_id,relationship):
    number=Decimal(value) if type(value) is int or isinstance(value,Decimal) else None
    if number is not None:
        with localcontext() as ctx:
            ctx.prec=60
            if not number.is_finite() or abs(number)>=Decimal(10)**24 or number.quantize(Decimal('0.000001'))!=number:
                raise ValueError('attribute:unsupported_decimal_precision')
    return {'text_value':value if isinstance(value,str) else None,'number_value':number,
            'boolean_value':value if type(value) is bool else None,'unit':unit,'qualifier':None,
            'raw_value':json_text(raw),'raw_path':path,'original_unit':original_unit(raw,unit),
            'relationship_id':relationship,'mapping_id':mapping,'observation_id':observation_id,
            'source':descriptor['source'],'source_category':descriptor['category'],
            'schema_version':descriptor['schema_version'],'input_sha256':descriptor['sha256']}


def normalize_specs(raw,descriptor,classification,config,observation_id):
    specs=raw['specifications']
    if specs is None: return None,[],0,0
    if not isinstance(specs,(dict,list,str)): raise ValueError('specifications:invalid_type')
    attrs={}; issues=[]; matches=0
    dictionary={a['attribute_id']:a for a in config['dictionary']['attributes']}
    for m in config['mappings']:
        if (m['source'],m['source_category'],m['schema_version'])!=(descriptor['source'],descriptor['category'],str(descriptor['schema_version'])): continue
        if descriptor['file_id'] not in json.loads(m['source_file_ids']): continue
        if classification['subcategory'] not in json.loads(m['product_subtypes']): continue
        path=m['raw_specification_path']; value=pointer(raw,path)
        if value is MISSING or value is None: continue
        if isinstance(value,bool) or not isinstance(value,(str,int,Decimal)): continue
        g=json.loads(m['review_guard'])
        match=re.fullmatch(g['pattern'],str(value).strip(),re.I)
        if not match: continue
        if 'additional_guard' in g and not (isinstance(raw.get('brand'),str) and isinstance(value,str) and
                                           raw['brand'].strip() and raw['brand'].strip().casefold()==value.strip().casefold()): continue
        op=g['operation']; aid=m['canonical_attribute_id']; unit=g['unit']
        try:
            if op=='pixel_pair_preserve_dimensions':
                parsed=parse_atomic('resolution',str(value),{})
            elif op=='exact_decimal': parsed={aid:(Decimal(match['number']),unit)}
            elif op=='exact_integer':
                if isinstance(value,Decimal): raise ValueError('attribute:integer_type')
                parsed={aid:(int(match['number']),unit)}
            elif op=='uppercase_text': parsed={aid:(match['text'].upper(),unit)}
            elif op=='trim_text_preserve_claim': parsed={aid:(match['text'].strip(),unit)}
            else: raise ValueError('attribute:unknown_operation')
            relationship=hash_value([observation_id,path,m['mapping_id']])
            pending=[]
            for key,(v,u) in parsed.items():
                key=dictionary[key].get('compatibility_alias_of',key)
                pending.append((key,atomic_value(key,v,u,path,value,m['mapping_id'],descriptor,observation_id,relationship)))
            for key,v in pending: attrs.setdefault(key,[]).append(v)
            matches+=1
        except (ValueError,InvalidOperation) as exc: issues.append(str(exc))
    for b in config.get('atomic_bindings_v2',[]):
        if b.get('status')!='APPROVED' or b.get('enabled') is not True: continue
        if not b.get('reviewer') or not b.get('review_evidence'): continue
        if (b['source'],b['source_category'],str(b['schema_version']))!=(descriptor['source'],descriptor['category'],str(descriptor['schema_version'])): continue
        if descriptor['file_id'] not in b['file_ids'] or classification['subcategory'] not in b['product_subtypes']: continue
        value=pointer(raw,b['raw_path'])
        if value is MISSING or value is None: continue
        try:
            parsed=parse_atomic(b['parser'],value,b['context'])
            relation=hash_value([observation_id,b['raw_path'],b['binding_id']]); pending=[]
            for key,(v,u) in parsed.items():
                definition=dictionary[key]
                if classification['subcategory'] not in definition['applicable_subcategories']:
                    raise ValueError('attribute:dictionary_subtype_gate')
                if u!=definition['canonical_unit']: raise ValueError('attribute:canonical_unit_mismatch')
                key=definition.get('compatibility_alias_of',key)
                pending.append((key,atomic_value(key,v,u,b['raw_path'],value,b['binding_id'],descriptor,observation_id,relation)))
            for key,v in pending: attrs.setdefault(key,[]).append(v)
            matches+=1
        except (ValueError,KeyError,InvalidOperation) as exc: issues.append('atomic_binding:'+str(exc))
    # Keep the complete root including containers/empty objects/NULL children.
    # Mapped originals are retained here too; relation IDs preserve multi-output claims.
    leaf_rows=[]
    mapped_paths={claim.get('raw_path') for values in attrs.values() for claim in values}
    for key,value,path in leaves(specs):
        reason='MAPPED' if path in mapped_paths else 'UNMAPPED'
        if re.search(r'parent_product_id|seo|cross.?sell|filter|related',norm(path)):
            reason='METADATA'
        leaf_rows.append({'raw_path':'/specifications'+path,'source_key':key,
                          'raw_value_json':json_text(value),'status':reason})
    unmapped={'/specifications':json_text(specs),
              '/specification_claims':json_text(leaf_rows)}
    return {'attributes':attrs,'unmapped':unmapped},issues,matches,len(leaf_rows)


def normalize(raw,descriptor,config,observation_id):
    if not isinstance(raw,dict) or set(raw)!=set(FIELDS): raise ValueError('schema:22_field_mismatch')
    if (raw['source'],raw['category'])!=(descriptor['source'],descriptor['category']): raise ValueError('input:source_category_mismatch')
    product=dict.fromkeys(FIELDS); issues=[]
    specials={'original_price','price','discount_percent','rating','stock_quantity','review_count','is_pre_order','buying_options','specifications','crawler_at'}
    for key in set(FIELDS)-specials:
        value=raw[key]
        if key=='item_id' and type(value) is int: value=str(value)
        if value is not None and not isinstance(value,str): raise ValueError(key+':invalid_type')
        product[key]=value if value is None or value.strip() else None
        if value is not None and product[key] is None: issues.append(key+':empty_string')
    if any(not product[k] for k in ('source','marketplace','product_name')): raise ValueError('core_fields:missing')
    for key,p,s,upper in [('price',20,4,None),('original_price',20,4,None),('discount_percent',9,4,100),('rating',12,4,None)]:
        product[key]=fixed_decimal(raw,key,p,s,upper)
        if isinstance(raw[key],str): issues.append(key+':explicit_percent_string_parsed')
    for key in ('stock_quantity','review_count'):
        value=raw[key]
        if value is not None and (type(value) is not int or not 0<=value<=9223372036854775807): raise ValueError(key+':invalid_integer')
        product[key]=value
    for key in ('buying_options','is_pre_order'):
        value=raw[key]
        if key=='is_pre_order': valid=value is None or type(value) is bool
        else: valid=value is None or isinstance(value,list) and all(isinstance(x,str) for x in value)
        if not valid: raise ValueError(key+':invalid_type')
        product[key]=value
    stamp=raw['crawler_at']
    try:
        if not isinstance(stamp,str) or re.search(r'\.\d{7,}',stamp): raise ValueError('timestamp precision')
        parsed=datetime.fromisoformat(stamp.replace('Z','+00:00'))
        if parsed.utcoffset() is None: raise ValueError('timezone required')
        product['crawler_at']=parsed.astimezone(timezone.utc).replace(tzinfo=None)
    except (ValueError,OverflowError): issues.append('crawler_at:invalid_or_naive')
    classification=classify(raw,config)
    # Preserve the crawler's source category in the canonical product. Taxonomy
    # classification is separate evidence and may abstain when the product name
    # and specifications do not prove a canonical subcategory.
    product['category']=raw['category']
    if classification['subcategory'] is None: issues.append('taxonomy:UNKNOWN')
    product['specifications'],spec_issues,mapped,total=normalize_specs(raw,descriptor,classification,config,observation_id)
    # A null specifications payload is valid source evidence. Keep it NULL for
    # the canonical product; only attach raw description evidence when the
    # normalizer produced a specifications envelope.
    raw_description = raw.get('description')
    product['description'] = clean_description(raw_description)
    if raw_description is not None and product['specifications'] is not None:
        product['specifications']['unmapped']['/description'] = json_text(raw_description)
    issues.extend(spec_issues)
    if raw['source']=='fptshop': issues.append('specifications:insufficient_product_section_extraction')
    if raw['source']=='phongvu': issues.append('specifications:metadata_is_not_hardware')
    if product['price'] is None or product['price']==0: issues.append('price:null_or_zero_not_inferred')
    if product['price'] is not None and product['original_price'] is not None and product['price']>product['original_price']: issues.append('price:above_original')
    if product['currency'] is None: issues.append('currency:missing')
    if product['rating'] is not None: issues.append('rating:scale_unverified')
    if product['stock_quantity'] is not None: issues.append('stock_quantity:semantics_unverified')
    if raw['product_url'] is not None and normalized_url(raw['product_url']) is None: issues.append('product_url:invalid')
    return product,classification,sorted(set(issues)),mapped,total
