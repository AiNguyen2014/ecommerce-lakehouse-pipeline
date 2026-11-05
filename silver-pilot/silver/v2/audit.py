"""Read-only full snapshot validation; bounded counters and fixture joins only."""
import csv
import hashlib
import json
from collections import Counter,defaultdict
from pathlib import Path

from . import core,inputs


def write_json(path,value):
    with Path(path).open('x',encoding='utf8') as f: f.write(core.json_text(value)+'\n')


def write_csv(path,rows,fields):
    with Path(path).open('x',encoding='utf-8-sig',newline='') as f:
        writer=csv.DictWriter(f,fieldnames=fields); writer.writeheader()
        for r in rows:
            writer.writerow({k:core.json_text(v) if isinstance(v,(dict,list)) else v for k,v in r.items()})


def taxonomy_evaluation(root,actual,output):
    folder=Path(root)/'eda/reports/silver_ground_truth_F_20261027'
    manifest=json.loads((folder/'ground_truth_manifest.json').read_text(encoding='utf8'))
    gt_path=folder/'ground_truth_v1.jsonl'
    if inputs.file_hash(gt_path)!=manifest['outputs_sha256']['ground_truth_v1.jsonl']: raise ValueError('ground_truth:hash_changed')
    with gt_path.open(encoding='utf8') as f: ground_truth=[json.loads(l) for l in f]
    rows=[]; counts=Counter(); confusion=Counter(); sources=defaultdict(Counter)
    for g in ground_truth:
        if not (g['evidence_tier']=='verified_local' and g['review_decision']=='APPROVE' and
                g['adjudication_status']=='CONFIRMED_LABELS' and g['fixture_kind']=='TAXONOMY_PRODUCT' and g['approved_taxonomy_label']): continue
        ref=g['raw_product_reference']; key=(ref['path'],ref['line'])
        prediction=actual.get(key)
        if prediction is None: counts['NO_ACTUAL_CLASSIFIER_RESULT']+=1; continue
        if prediction['raw_line_sha256']!=ref['raw_line_sha256'] or prediction['input_sha256']!=ref['input_sha256']:
            raise ValueError('ground_truth:raw_reference_mismatch')
        label=prediction['classification']['subcategory']; truth=g['approved_taxonomy_label']
        outcome='ABSTENTION' if label is None else ('CORRECT' if label==truth else 'INCORRECT')
        counts[outcome]+=1; confusion[(truth,label or 'UNKNOWN')]+=1; sources[g['source']][outcome]+=1
        rows.append({'fixture_id':g['fixture_id'],'source':g['source'],'ground_truth':truth,
                     'prediction':label,'outcome':outcome,'evidence':prediction['classification']})
    n=len(rows); pairs=counts['CORRECT']+counts['INCORRECT']
    metric={'confirmed_verified_labels':327,'actual_results':n,'prediction_pairs':pairs,'correct':counts['CORRECT'],
            'incorrect':counts['INCORRECT'],'abstentions':counts['ABSTENTION'],
            'end_to_end_accuracy':counts['CORRECT']/n if n and pairs else 'NOT_MEASURABLE',
            'selective_accuracy':counts['CORRECT']/pairs if pairs else 'NOT_MEASURABLE',
            'abstention_rate':counts['ABSTENTION']/n if n else 'NOT_MEASURABLE',
            'diagnostic_in_accuracy_denominator':0,'no_actual_result':counts['NO_ACTUAL_CLASSIFIER_RESULT'],
            'by_supplier':{s:dict(v) for s,v in sources.items()},'attribute_semantic_accuracy':'NOT_MEASURABLE',
            'attribute_expected_value_unit_pairs':0}
    write_csv(output/'taxonomy_predictions.csv',rows,['fixture_id','source','ground_truth','prediction','outcome','evidence'])
    write_csv(output/'confusion_matrix.csv',[{'ground_truth':a,'prediction':b,'count':n} for (a,b),n in sorted(confusion.items())],['ground_truth','prediction','count'])
    return metric


def run(config,root,output,representative=False,export_preview=False):
    output=Path(output)
    if output.exists(): raise FileExistsError('report:output_exists_no_overwrite')
    selected,coverage=inputs.select_inputs(config,representative)
    custody=[inputs.validate_descriptor(d,root) for d in selected]
    output.mkdir(parents=True)
    fixture_path=Path(root)/'eda/reports/silver_semantic_validation_E_20261027/labelled_fixtures.jsonl'
    targets=set()
    with fixture_path.open(encoding='utf8') as f:
        for line in f:
            fixture=json.loads(line)
            if fixture['fixture_kind']=='TAXONOMY_PRODUCT':
                ref=fixture['raw_product_reference']; targets.add((ref['path'],ref['line']))
    totals=Counter(); issues=Counter(); by_unit=defaultdict(Counter); by_source=defaultdict(Counter); attrs=Counter(); actual={}
    preview=(output/'products_preview.jsonl').open('x',encoding='utf8') if export_preview else None
    quarantine=(output/'quarantine_preview.jsonl').open('x',encoding='utf8') if export_preview else None
    try:
        for d in selected:
            unit=d['source']+'/'+d['category']
            for o in inputs.file_observations(d,root,config):
                totals['processed_observations']+=1; by_unit[unit]['processed']+=1; by_source[d['source']]['processed']+=1
                issues.update(o['issues'])
                key=(d['path'],o['line_number'])
                if key in targets and o['classification_json'] is not None:
                    actual[key]={'classification':json.loads(o['classification_json']),
                                 'raw_line_sha256':o['raw_line_sha256'],'input_sha256':o['input_sha256']}
                if not o['valid']:
                    totals['quarantined']+=1; by_unit[unit]['quarantined']+=1
                    if quarantine: quarantine.write(core.json_text(o)+'\n')
                    continue
                totals['valid']+=1; by_unit[unit]['valid']+=1; by_source[d['source']]['valid']+=1
                product=o['product']; raw=core.strict_json(o['raw_json'])
                if set(product)!=set(core.FIELDS): raise RuntimeError('contract:22_fields')
                if raw['specifications'] is None:
                    if product['specifications'] is not None: raise RuntimeError('preservation:null_specifications')
                else:
                    retained=core.strict_json(product['specifications']['unmapped']['/specifications'])
                    if core.hash_value(retained)!=core.hash_value(raw['specifications']): raise RuntimeError('preservation:raw_specifications')
                totals['raw_specifications_preserved']+=1
                totals['mapped_source_paths']+=o['mapped_paths']; totals['raw_scalar_paths']+=o['technical_paths']
                if product['category'] is None: totals['taxonomy_unknown']+=1
                attributes=product['specifications']['attributes'] if product['specifications'] else {}
                if attributes:
                    totals['products_with_attributes']+=1; by_unit[unit]['products_with_attributes']+=1; by_source[d['source']]['products_with_attributes']+=1
                attrs.update({k:len(v) for k,v in attributes.items()})
                totals['identity_'+o['identity_status']]+=1
                if preview: preview.write(core.json_text(product)+'\n')
    finally:
        if preview: preview.close()
        if quarantine: quarantine.close()
    if totals['processed_observations']!=coverage['selected_expected_observations']: raise RuntimeError('reconciliation:input_count')
    if totals['valid']+totals['quarantined']!=totals['processed_observations']: raise RuntimeError('reconciliation:observation_status')
    taxonomy=taxonomy_evaluation(root,actual,output)
    report={'version':core.VERSION,'execution':'HOST_COMPLETE_SCAN_NO_SPARK_NO_ICEBERG',
            'coverage':coverage,'counts':dict(totals),'issues':dict(issues),
            'by_supplier':{k:dict(v) for k,v in sorted(by_source.items())},
            'attributes':dict(attrs),'taxonomy_evaluation':taxonomy,
            'current_publication':'BLOCKED_UNVERIFIED_IDENTITY_POLICIES_EMPTY',
            'preservation_denominator':'valid normalized observations; invalid originals retained in quarantine evidence',
            'schema_22':'PASS','attribute_dictionary_count':len(config['dictionary']['attributes']),
            'legacy_attribute_ids':54,'independent_attribute_expected_value_unit_pairs':0,
            'attribute_semantic_accuracy':'NOT_MEASURABLE','spark_execution':'NOT_MEASURABLE_NOT_RUN_IN_HOST_AUDIT',
            'input_custody':custody,'config_hash':core.hash_value(config)}
    unit_rows=[]
    for u in config['units']:
        key=u['source']+'/'+u['category']; metrics=by_unit[key]
        unit_rows.append({'unit_id':key,'source':u['source'],'category':u['category'],
                          'verified_data_available':any(d['eligibility']=='verified_local' and (d['source'],d['category'])==(u['source'],u['category']) for d in config['snapshot']),
                          'processed':metrics['processed'],'valid':metrics['valid'],'quarantined':metrics['quarantined'],
                          'products_with_attributes':metrics['products_with_attributes']})
    write_csv(output/'unit_reconciliation.csv',unit_rows,list(unit_rows[0]))
    write_json(output/'quality_report.json',report)
    print(json.dumps({'output':str(output),'coverage':coverage,'counts':dict(totals),'taxonomy':taxonomy},ensure_ascii=True))
    return report
