"""Verified file selection and bounded, sequential JSONL processing per worker."""
import base64
import hashlib
import json
from collections import Counter
from pathlib import Path

from . import core


def safe_path(root,relative):
    root=Path(root).resolve(); path=(root/relative).resolve()
    if not path.is_relative_to(root): raise ValueError('input:path_escape')
    return path


def file_hash(path):
    h=hashlib.sha256()
    with Path(path).open('rb') as f:
        for chunk in iter(lambda:f.read(1024*1024),b''): h.update(chunk)
    return h.hexdigest()


def select_inputs(config,representative=False):
    units={(u['source'],u['category']) for u in config['units']}
    snapshot=config['snapshot']
    selected=[d for d in snapshot if d['eligibility']=='verified_local']
    verified={(d['source'],d['category']) for d in selected}
    diagnostics={(d['source'],d['category']) for d in snapshot if d['eligibility']!='verified_local'}-verified
    if not verified<=units or len(snapshot)>config['limits']['files']: raise ValueError('input:registry_or_file_limit')
    coverage={'configured_units':len(units),'verified_units':len(verified),'diagnostic_only_units':len(diagnostics),
              'missing_units':[list(u) for u in sorted(units-verified)],'eligible_files':len(selected),
              'excluded_files':len(snapshot)-len(selected),'excluded_file_tiers':dict(Counter(d['eligibility'] for d in snapshot if d['eligibility']!='verified_local'))}
    if representative:
        chosen={}
        for d in selected: chosen.setdefault((d['source'],d['schema_version']),d)
        selected=list(chosen.values())
    if sum(d['bytes'] for d in selected)>config['limits']['total_bytes']: raise ValueError('input:byte_limit')
    if sum(d['statistics'].get('physical_lines',0) for d in selected)>config['limits']['observations']: raise ValueError('input:record_limit')
    coverage.update(selected_files=len(selected),selected_units=len({(d['source'],d['category']) for d in selected}),
                    selected_expected_observations=sum(d['statistics']['product_records'] for d in selected),
                    processing_scan='COMPLETE_SELECTED_FILES',representative=representative)
    return sorted(selected,key=lambda d:(d['ingest_date'],d['batch_id'],d['path'])),coverage


def validate_descriptor(d,root):
    if d['eligibility']!='verified_local' or not all(d['control_checks'].values()): raise ValueError('input:unverified_descriptor')
    path=safe_path(root,d['path'])
    if path.stat().st_size!=d['bytes'] or file_hash(path)!=d['sha256']: raise ValueError('input:bytes_or_hash_mismatch')
    manifest_path=safe_path(root,d['manifest_path'])
    manifest=json.loads(manifest_path.read_text(encoding='utf8'))
    if manifest['status']!='success' or manifest['schema_version']!=d['schema_version'] or set(manifest['schema_fields'])!=set(core.FIELDS):
        raise ValueError('input:manifest_schema_status')
    candidates=[u for u in manifest['units'] if (u['source'],u['category'],u['batch_id'],u['ingest_date'])==
                (d['source'],d['category'],d['batch_id'],d['ingest_date'])]
    if len(candidates)!=1: raise ValueError('input:ambiguous_manifest_unit')
    u=candidates[0]; descriptor=u['jsonl']
    actual_path=safe_path(root,'data/processed/'+descriptor['path'])
    if actual_path!=path or descriptor['sha256']!=d['sha256'] or descriptor['bytes']!=d['bytes'] or u['records']!=d['statistics']['product_records']:
        raise ValueError('input:manifest_descriptor_mismatch')
    marker=safe_path(root,'data/processed/'+u['marker'])
    if not marker.is_file(): raise ValueError('input:success_marker_missing')
    return {'file_id':d['file_id'],'path':d['path'],'sha256':d['sha256'],'bytes':d['bytes'],
            'manifest_sha256':file_hash(manifest_path),'success_marker_sha256':file_hash(marker)}


def observation(raw_line,line_number,d,config):
    oid=core.hash_value(['bronze-observation-v2',d['source'],d['category'],d['ingest_date'],d['batch_id'],d['path'],d['sha256'],line_number])
    obs={'observation_id':oid,'file_key':core.hash_value([d['source'],d['category'],d['ingest_date'],d['batch_id'],d['path']]),
         'file_id':d['file_id'],'source':d['source'],'source_category':d['category'],'schema_version':d['schema_version'],
         'batch_id':d['batch_id'],'ingest_date':d['ingest_date'],'logical_path':d['path'],'input_sha256':d['sha256'],
         'line_number':line_number,'raw_line_sha256':hashlib.sha256(raw_line).hexdigest(),'raw_json':None,
         'raw_line_base64':None,'valid':False,'issues':[],'product':None,'classification_json':None,
         'listing_id':None,'identity_status':'NOT_APPLICABLE','identity_evidence':None,'identity_method':None,
         'url_anchor':None,'item_anchor':None,'candidate_id':None,'raw_hash':None,'state_hash':None,
         'price_hash':None,'spec_hash':None,'other_hash':None,'event_time':None,'mapped_paths':0,'technical_paths':0}
    try:
        raw=core.strict_json(raw_line.decode('utf8'))
        obs['raw_json']=core.json_text(raw)
        if isinstance(raw,dict): obs['classification_json']=core.json_text(core.classify(raw,config))
        product,classification,issues,mapped,total=core.normalize(raw,d,config,oid)
        resolved=core.identity(raw,config['identity_policies'])
        anchor=core.normalized_url(raw['product_url'])
        identity_scope=[raw['source'],raw['marketplace']]
        item=core.hash_value([*identity_scope,'item_id',raw['item_id']]) if raw['item_id'] not in (None,'') else None
        url=core.hash_value([*identity_scope,'url',anchor]) if anchor else None
        obs.update(valid=True,product=product,classification_json=core.json_text(classification),issues=issues,
                   listing_id=resolved['listing_id'],identity_status=resolved['status'],identity_evidence=resolved['evidence'],
                   identity_method=resolved['method'],url_anchor=url,item_anchor=item,candidate_id=item or url,
                   raw_hash=core.hash_value(raw),state_hash=core.hash_value({k:raw[k] for k in core.FIELDS if k!='crawler_at'}),
                   price_hash=core.hash_value({k:raw[k] for k in ('price','original_price','discount_percent','currency')}),
                   spec_hash=core.hash_value(raw['specifications']),
                   other_hash=core.hash_value({k:raw[k] for k in core.FIELDS if k not in ('price','original_price','discount_percent','currency','specifications','crawler_at')}),
                   event_time=product['crawler_at'],mapped_paths=mapped,technical_paths=total)
    except (ValueError,TypeError,OverflowError,RecursionError) as exc:
        obs['issues']=[str(exc) if str(exc) else type(exc).__name__]
        if obs['raw_json'] is None: obs['raw_line_base64']=base64.b64encode(raw_line).decode('ascii')
    return obs


def file_observations(d,root,config):
    if d['eligibility']!='verified_local': raise ValueError('input:diagnostic_only')
    path=safe_path(root,d['path']); before=path.stat(); h=hashlib.sha256(); n=0
    with path.open('rb') as f:
        while raw:=f.readline(config['limits']['line_bytes']+1):
            if len(raw)>config['limits']['line_bytes']: raise ValueError('input:line_byte_cap')
            h.update(raw); n+=1
            if n>config['limits']['observations']: raise ValueError('input:physical_line_cap')
            yield observation(raw,n,d,config)
    after=path.stat()
    if (before.st_size,before.st_mtime_ns)!=(after.st_size,after.st_mtime_ns) or h.hexdigest()!=d['sha256'] or n!=d['statistics']['physical_lines']:
        raise ValueError('input:changed_or_count_mismatch_abort')
