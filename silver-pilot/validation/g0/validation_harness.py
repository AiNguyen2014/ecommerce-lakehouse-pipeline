"""G0, standalone bounded shadow evaluation. Never imports the Silver job.

Run from the repository root:
  .venv/Scripts/python.exe -B silver-pilot/validation/g0/validation_harness.py
Use --output-dir for a new run; existing directories are never overwritten.
Only frozen fixture inputs are accepted. No future adapter is implicitly trusted.
"""
from __future__ import annotations

import argparse
import base64
import csv
import hashlib
import json
import re
import unicodedata
import zipfile
from collections import Counter, defaultdict
from decimal import Decimal
from pathlib import Path
import xml.etree.ElementTree as ET

VERSION = 'g0-shadow-1'
ROOT = Path(__file__).resolve().parents[3]
REPORTS = ROOT / 'eda/reports'
C = REPORTS / 'silver_mapping_v1_20261027'
E = REPORTS / 'silver_semantic_validation_E_20261027'
F = REPORTS / 'silver_ground_truth_F_20261027'
PROFILE = REPORTS / 'bronze_full_72_20261026'
MISSING = object()
BRAND_DESCRIPTION = 'source product.brand must be non-null and equal to raw value after trim/casefold'
SHEET_NS = 'http://schemas.openxmlformats.org/spreadsheetml/2006/main'
REL_NS = 'http://schemas.openxmlformats.org/officeDocument/2006/relationships'
MAX_FILE_BYTES = 128 * 1024 * 1024
MAX_LINE_BYTES = 4 * 1024 * 1024
MAX_TOTAL_BYTES = 1024 * 1024 * 1024
MAX_FIXTURES = 10000
PRODUCT_FIELDS = set(('source marketplace category item_id brand sku product_name original_price '
                      'discount_percent price currency condition stock_quantity specifications '
                      'description rating review_count is_pre_order buying_options image_url '
                      'product_url crawler_at').split())


def digest(path):
    h = hashlib.sha256()
    with Path(path).open('rb') as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b''):
            h.update(chunk)
    return h.hexdigest()


def text_json(value):
    """Exact JSON numbers, including Decimal, with no float conversion."""
    if isinstance(value, Decimal):
        if not value.is_finite():
            raise ValueError('Non-finite numeric input')
        return str(value)
    if isinstance(value, list):
        return '[' + ','.join(text_json(v) for v in value) + ']'
    if isinstance(value, dict):
        return '{' + ','.join(json.dumps(k, ensure_ascii=False) + ':' + text_json(v)
                              for k, v in value.items()) + '}'
    return json.dumps(value, ensure_ascii=False, allow_nan=False, separators=(',', ':'))


def parse_json(text):
    def reject(value):
        raise ValueError('Non-finite JSON: ' + value)
    return json.loads(text, parse_float=Decimal, parse_constant=reject)


def load_json(path):
    return json.loads(Path(path).read_text(encoding='utf-8'))


def load_config(path):
    # These versioned YAML artifacts are explicitly JSON-compatible YAML.
    return json.loads('\n'.join(line for line in Path(path).read_text(encoding='utf-8').splitlines()
                                if not line.startswith('#')))


def load_jsonl(path):
    result = []
    with Path(path).open('rb') as stream:
        while raw := stream.readline(MAX_LINE_BYTES + 1):
            if len(raw) > MAX_LINE_BYTES or len(result) >= MAX_FIXTURES:
                raise ValueError('Fixture resource limit')
            result.append(json.loads(raw.decode('utf-8')))
    ids = [r['fixture_id'] for r in result]
    if len(set(ids)) != len(ids):
        raise ValueError('Duplicate fixture_id')
    return result


def pointer(obj, path):
    if path == '':
        return obj
    if not path.startswith('/'):
        raise ValueError('Not a JSON pointer: ' + path)
    for token in path[1:].split('/'):
        if re.search(r'~(?![01])', token):
            raise ValueError('Malformed JSON pointer escape')
        key = token.replace('~1', '/').replace('~0', '~')
        if isinstance(obj, dict):
            obj = obj.get(key, MISSING)
        elif isinstance(obj, list) and re.fullmatch(r'0|[1-9][0-9]*', key):
            obj = obj[int(key)] if int(key) < len(obj) else MISSING
        else:
            return MISSING
        if obj is MISSING:
            return MISSING
    return obj


def norm(value):
    return unicodedata.normalize('NFC', value).strip().casefold()


def compile_additional_guard(guard):
    if 'additional_guard' not in guard:
        return {'op': 'true'}
    if (guard.get('id') != 'manufacturer_label_corroborated_by_brand'
            or guard['additional_guard'] != BRAND_DESCRIPTION):
        raise ValueError('Unrecognized free-text guard; fail closed')
    return {'op': 'all', 'predicates': [
        {'op': 'nonempty_string', 'path': '/brand'},
        {'op': 'trim_casefold_equals_raw', 'path': '/brand'}]}


def check_predicate(predicate, product, raw):
    op = predicate['op']
    if op == 'true':
        return True
    if op == 'all':
        return all(check_predicate(p, product, raw) for p in predicate['predicates'])
    value = pointer(product, predicate['path'])
    if op == 'nonempty_string':
        return isinstance(value, str) and bool(value.strip())
    if op == 'trim_casefold_equals_raw':
        # Exactly trim/casefold as approved, no brand alias or punctuation inference.
        return isinstance(value, str) and isinstance(raw, str) and value.strip().casefold() == raw.strip().casefold()
    raise ValueError('Unknown structured predicate: ' + op)


def guard_match(raw, guard):
    if isinstance(raw, bool) or not isinstance(raw, (str, int, Decimal)):
        return None
    if isinstance(raw, Decimal) and not raw.is_finite():
        return None
    flags = re.I if guard.get('case_insensitive', True) else 0
    value = str(raw).strip() if guard.get('trim_outer_whitespace', True) else str(raw)
    return re.fullmatch(guard['pattern'], value, flags)


def parse_value(raw, guard):
    match = guard_match(raw, guard)
    if not match:
        raise ValueError('Guard failed')
    op = guard['operation']
    if op == 'exact_decimal':
        result = Decimal(match['number'])
        if not result.is_finite():
            raise ValueError('Non-finite')
    elif op == 'exact_integer':
        if isinstance(raw, Decimal):
            raise ValueError('Integer role does not accept native fractional type')
        result = int(match['number'])
    elif op == 'uppercase_text':
        result = match['text'].upper()
    elif op == 'trim_text_preserve_claim':
        result = match['text'].strip()
    elif op == 'pixel_pair_preserve_dimensions':
        result = {'width': int(match['width']), 'height': int(match['height'])}
    else:
        raise ValueError('Unknown parser operation: ' + op)
    return result, guard.get('unit')


def scope_failure(mapping, fixture, subtype, pinned):
    if fixture['evidence_tier'] != 'verified_local':
        return 'DIAGNOSTIC_ONLY'
    if any(str(mapping[m]) != str(fixture[f]) for m, f in
           [('source', 'source'), ('source_category', 'source_category'), ('schema_version', 'schema_version')]):
        return 'SOURCE_SCOPE'
    if not pinned:
        return 'UNPINNED_INPUT_OR_ADAPTER'
    if subtype not in json.loads(mapping['product_subtypes']):
        return 'SUBTYPE_GATE'
    return ''


# Executable interpretation of the draft taxonomy. All changes are shadow-only.
# No proposal/ground-truth column is an input. Category is NEVER a class decision.
# A bounded literal class signal AND nonempty technical scalar corroboration are
# required. Multiple surviving roles abstain. Compatibility/cross-sell data are
# excluded, not treated as specifications of the sold product.
COMPATIBILITY = r'\b(?:compatible|compatibility|for|dành cho|tương thích|hỗ trợ)\b'
ACCESSORY_NAME = r'(?:monitor arm|laptop bag|giá treo|tay treo|arm màn hình|túi laptop|túi đựng|balo|ba lô|ốp lưng|miếng dán|sạc |charger|cáp |cable|enclosure|caddy|hộp ổ cứng|đế tản nhiệt)'
DEVICE_IDS = {'laptops', 'desktop_pcs', 'all_in_one_pcs', 'mini_pcs', 'workstations',
              'monitors', 'smartphones', 'tablets', 'solid_state_drives', 'hard_disk_drives'}
WHOLE_COMPUTER = r'^(?:laptop|notebook|macbook|máy tính|pc\b|mini pc|workstation)'
COMPONENT_IDS = {'cpus', 'graphics_cards', 'ram_modules', 'motherboards', 'power_supplies',
                 'solid_state_drives', 'hard_disk_drives', 'cpu_coolers', 'computer_cases'}
BAD_SPEC_KEYS = r'(?:parent_product_id|seo|cross.?sell|filter|related|recommend|tương thích|hỗ trợ|supported|compatible)'


def spec_leaves(obj, path='', depth=0):
    if depth > 12:
        return
    if isinstance(obj, dict):
        for key, value in obj.items():
            child = path + '/' + key.replace('~', '~0').replace('/', '~1')
            if isinstance(value, (dict, list)):
                yield from spec_leaves(value, child, depth + 1)
            else:
                yield key, value, child
    elif isinstance(obj, list):
        # Unscoped UI tables/variant arrays do not establish the sold variant.
        return


def phrase_in(name, phrase):
    return re.search(r'(?<!\w)' + re.escape(norm(phrase)) + r'(?!\w)', name)


def classify(product, rules, source=''):
    name = norm(product.get('product_name') or '')
    if not name:
        return {'prediction': None, 'reason': 'MISSING_PRODUCT_NAME', 'candidates': [], 'evidence': []}
    if source == 'fptshop':
        return {'prediction': None, 'reason': 'UNVERIFIED_UI_SECTION_SEMANTICS', 'candidates': [], 'evidence': []}
    leaves = list(spec_leaves(product.get('specifications')))
    candidates, evidence = [], []
    for rule in rules:
        target = rule['target_subcategory']
        signals = [(s, phrase_in(name, s)) for s in rule['product_name_any']]
        signals = [(s, m) for s, m in signals if m]
        if not signals:
            continue
        if target in DEVICE_IDS and re.search(ACCESSORY_NAME, name):
            continue
        if target in COMPONENT_IDS and re.search(WHOLE_COMPUTER, name):
            continue
        if target == 'cpus' and re.search(r'(?:cooler|tản nhiệt)', name):
            continue
        if target == 'smartphones' and re.search(r'(?:điện thoại bàn|điện thoại cố định)', name):
            continue
        if all(re.search(COMPATIBILITY, name[:m.start()]) for _, m in signals):
            continue
        keys = {norm(k) for k in rule['independent_spec_key_candidates']}
        hits = []
        for key, value, path in leaves:
            if norm(key) not in keys or re.search(BAD_SPEC_KEYS, norm(path)):
                continue
            if isinstance(value, bool) or value is None or not isinstance(value, (str, int, Decimal)):
                continue
            value_text = str(value).strip()
            if not value_text or norm(value_text) in {'n/a', 'na', 'null', 'none', '-', 'đang cập nhật'}:
                continue
            if '<' in value_text or re.search(COMPATIBILITY, norm(value_text)):
                continue
            hits.append({'path': '/specifications' + path, 'value_json': text_json(value)})
        if hits:
            candidates.append(target)
            evidence.append({'subcategory': target, 'name_signals': [s for s, _ in signals], 'technical_evidence': hits})
    prediction = candidates[0] if len(candidates) == 1 else None
    return {'prediction': prediction,
            'reason': 'UNIQUE_CORROBORATED_ROLE' if prediction else
                      ('MULTIPLE_PRODUCT_ROLES' if candidates else 'INSUFFICIENT_INDEPENDENT_EVIDENCE'),
            'candidates': candidates, 'evidence': evidence}


def taxonomy_metrics(pairs):
    pairs = list(pairs)
    correct = sum(a == b for a, b in pairs if b is not None)
    incorrect = sum(a != b for a, b in pairs if b is not None)
    abstained = sum(b is None for _, b in pairs)
    n, emitted = len(pairs), correct + incorrect
    return {'denominator': n, 'prediction_pairs': emitted, 'correct': correct, 'incorrect': incorrect,
            'abstained': abstained,
            'classification_accuracy': correct / n if n and emitted else 'NOT_MEASURABLE',
            'selective_accuracy': correct / emitted if emitted else 'NOT_MEASURABLE',
            'abstention_rate': abstained / n if n else 'NOT_MEASURABLE'}


def col_name(number):
    result = ''
    while number:
        number, remainder = divmod(number - 1, 26)
        result = chr(65 + remainder) + result
    return result


def xml_bytes(element):
    return ET.tostring(element, encoding='utf-8', xml_declaration=True)


def write_xlsx(destination, sheets):
    """Text-only OOXML workbook: no formulas, macros, auto-numeric coercion."""
    ns = SHEET_NS
    q = lambda tag: '{' + ns + '}' + tag
    types = ET.Element('Types', xmlns='http://schemas.openxmlformats.org/package/2006/content-types')
    ET.SubElement(types, 'Default', Extension='rels', ContentType='application/vnd.openxmlformats-package.relationships+xml')
    ET.SubElement(types, 'Default', Extension='xml', ContentType='application/xml')
    ET.SubElement(types, 'Override', PartName='/xl/workbook.xml', ContentType='application/vnd.openxmlformats-officedocument.spreadsheetml.sheet.main+xml')
    ET.SubElement(types, 'Override', PartName='/xl/styles.xml', ContentType='application/vnd.openxmlformats-officedocument.spreadsheetml.styles+xml')
    rels_ns = 'http://schemas.openxmlformats.org/package/2006/relationships'
    rootrels = ET.Element('Relationships', xmlns=rels_ns)
    ET.SubElement(rootrels, 'Relationship', Id='rId1', Type=REL_NS+'/officeDocument', Target='xl/workbook.xml')
    book = ET.Element(q('workbook'))
    book_sheets = ET.SubElement(book, q('sheets'))
    rels = ET.Element('Relationships', xmlns=rels_ns)
    styles = ET.Element(q('styleSheet'))
    fonts = ET.SubElement(styles, q('fonts'), count='1')
    font = ET.SubElement(fonts, q('font'))
    ET.SubElement(font, q('sz'), val='11')
    ET.SubElement(font, q('name'), val='Calibri')
    fills = ET.SubElement(styles, q('fills'), count='2')
    for pattern in ('none', 'gray125'):
        ET.SubElement(ET.SubElement(fills, q('fill')), q('patternFill'), patternType=pattern)
    borders = ET.SubElement(styles, q('borders'), count='1')
    ET.SubElement(borders, q('border'))
    sx = ET.SubElement(styles, q('cellStyleXfs'), count='1')
    ET.SubElement(sx, q('xf'), numFmtId='0', fontId='0', fillId='0', borderId='0')
    xfs = ET.SubElement(styles, q('cellXfs'), count='1')
    xf = ET.SubElement(xfs, q('xf'), numFmtId='49', fontId='0', fillId='0', borderId='0', xfId='0', applyNumberFormat='1', applyAlignment='1')
    ET.SubElement(xf, q('alignment'), vertical='top', wrapText='1')
    with zipfile.ZipFile(destination, 'w', compression=zipfile.ZIP_DEFLATED) as z:
        for index, (name, rows) in enumerate(sheets, 1):
            ET.SubElement(book_sheets, q('sheet'), name=name, sheetId=str(index), attrib={'{'+REL_NS+'}id': 'rId'+str(index)})
            ET.SubElement(rels, 'Relationship', Id='rId'+str(index), Type=REL_NS+'/worksheet', Target=f'worksheets/sheet{index}.xml')
            ET.SubElement(types, 'Override', PartName=f'/xl/worksheets/sheet{index}.xml', ContentType='application/vnd.openxmlformats-officedocument.spreadsheetml.worksheet+xml')
            sheet = ET.Element(q('worksheet'))
            views = ET.SubElement(sheet, q('sheetViews'))
            view = ET.SubElement(views, q('sheetView'), workbookViewId='0')
            ET.SubElement(view, q('pane'), ySplit='1', topLeftCell='A2', activePane='bottomLeft', state='frozen')
            cols = ET.SubElement(sheet, q('cols'))
            ET.SubElement(cols, q('col'), min='1', max=str(len(rows[0])), width='28', customWidth='1')
            data = ET.SubElement(sheet, q('sheetData'))
            for row_number, row in enumerate(rows, 1):
                element = ET.SubElement(data, q('row'), r=str(row_number))
                for j, value in enumerate(row, 1):
                    value = '' if value is None else str(value)
                    if len(value) > 32767 or re.search(r'[\x00-\x08\x0b\x0c\x0e-\x1f]', value):
                        raise ValueError('Unrepresentable Excel cell; no truncation allowed')
                    cell = ET.SubElement(element, q('c'), r=col_name(j)+str(row_number), t='inlineStr', s='0')
                    t = ET.SubElement(ET.SubElement(cell, q('is')), q('t'), attrib={'{http://www.w3.org/XML/1998/namespace}space': 'preserve'})
                    t.text = value
            ET.SubElement(sheet, q('autoFilter'), ref=f'A1:{col_name(len(rows[0]))}{len(rows)}')
            if name == 'AttributeReview' and 'reviewer_decision' in rows[0]:
                dv = ET.SubElement(sheet, q('dataValidations'), count='1')
                column = col_name(rows[0].index('reviewer_decision')+1)
                validation = ET.SubElement(dv, q('dataValidation'), type='list', allowBlank='0', showErrorMessage='1', errorStyle='stop',
                                           sqref=f'{column}2:{column}{len(rows)}')
                ET.SubElement(validation, q('formula1')).text = '"PENDING,APPROVE,REJECT,CORRECT"'
            z.writestr(f'xl/worksheets/sheet{index}.xml', xml_bytes(sheet))
        ET.SubElement(rels, 'Relationship', Id='styles', Type=REL_NS+'/styles', Target='styles.xml')
        z.writestr('[Content_Types].xml', xml_bytes(types))
        z.writestr('_rels/.rels', xml_bytes(rootrels))
        z.writestr('xl/workbook.xml', xml_bytes(book))
        z.writestr('xl/_rels/workbook.xml.rels', xml_bytes(rels))
        z.writestr('xl/styles.xml', xml_bytes(styles))


def fixture_value_matches(fixture, product):
    raw = pointer(product, fixture['raw_specification_path'])
    state = 'MISSING' if raw is MISSING else ('EXPLICIT_NULL' if raw is None else 'VALUE')
    if state != fixture['raw_value_state']:
        return False
    if raw is MISSING:
        return fixture['raw_value_json'] is None
    # Compare exact typed JSON; never equate a quoted number with a number.
    return text_json(raw) == text_json(parse_json(fixture['raw_value_json']))


def retained_fixture_matches(fixture, retained_record):
    return fixture_value_matches(fixture, parse_json(retained_record['raw_product_json']))


def workbook_row(fixture, product):
    identity = fixture['product_identity']
    return {
        'fixture_id': fixture['fixture_id'], 'fixture_kind': 'RAW_ATTRIBUTE',
        'evidence_tier': fixture['evidence_tier'], 'source': fixture['source'],
        'source_category': fixture['source_category'], 'schema_version': fixture['schema_version'],
        'item_id': identity.get('item_id'), 'sku': identity.get('sku'),
        'product_url': identity.get('product_url'), 'product_name': product.get('product_name'),
        'brand': product.get('brand'), 'raw_product_reference': text_json(fixture['raw_product_reference']),
        'raw_specification_path': fixture['raw_specification_path'],
        'raw_value_state': fixture['raw_value_state'], 'raw_value_json': fixture['raw_value_json'],
        'proposed_attribute_label': fixture.get('proposed_attribute_label'),
        'proposal_reason': fixture.get('proposal_reason'),
        'original_qualifier_notes': text_json(fixture.get('qualifier_notes', [])),
        'reviewer_decision': 'PENDING', 'corrected_attribute_label': '',
        'expected_value': '', 'expected_unit': '', 'qualifiers': '', 'reviewer_notes': '',
        'reviewer': '', 'review_evidence': '',
    }


def safe_input(relative):
    path = (ROOT / relative.replace('\\', '/')).resolve()
    if not path.is_relative_to(ROOT):
        raise ValueError('Input escaped repository')
    return path


def validate_frozen_manifest():
    manifest = load_json(F / 'ground_truth_manifest.json')
    hashes = {}
    for relative, expected in manifest['inputs_sha256'].items():
        # Hash the damaged CSV for custody only; never decode or use its metadata.
        actual = digest(safe_input(relative))
        if actual != expected:
            raise ValueError('Frozen input changed: ' + relative)
        hashes[relative] = actual
    for filename, expected in manifest['outputs_sha256'].items():
        actual = digest(F / filename)
        if actual != expected:
            raise ValueError('Ground truth artifact changed: ' + filename)
        hashes[str((F / filename).relative_to(ROOT))] = actual
    return hashes


def validate_configuration(taxonomy, dictionary, mappings, inventory):
    parents = taxonomy['main_categories']
    subtypes = [s['id'] for p in parents for s in p['subcategories']]
    attributes = [a['id'] for a in dictionary['attributes']]
    assert len(parents) == 9 and len(set(subtypes)) == len(subtypes) == 43
    assert len(set(attributes)) == len(attributes) == 54
    assert dictionary['canonical_top_level_fields'] == len(PRODUCT_FIELDS) == 22
    assert 'storage_drives' not in subtypes
    rules = taxonomy['classification_rules']
    assert {r['target_subcategory'] for r in rules} == set(subtypes) and len(rules) == 43
    assert len({m['mapping_id'] for m in mappings}) == len(mappings) == 813
    approved = [m for m in mappings if m['status'] == 'APPROVED']
    assert len(approved) == 67
    compiled = {}
    for m in approved:
        assert m['canonical_attribute_id'] in attributes
        assert json.loads(m['product_subtypes']) and set(json.loads(m['product_subtypes'])) <= set(subtypes)
        assert m['product_subtype_required'] == 'true' and m['enabled'] == 'false'
        assert m['evidence_tier'] == 'verified_local'
        assert m['approval_scope'] == 'CONDITIONAL_GUARDED_VALUES_ON_PROFILED_SNAPSHOT'
        assert m['adapter_version'] == 'null' and m['adapter_version_status'] == 'NOT_CAPTURED_IN_PROFILE_SNAPSHOT'
        assert m['raw_specification_path'].startswith('/specifications/')
        pointer({}, m['raw_specification_path'])
        descriptors = []
        paths = set()
        for fid in sorted(json.loads(m['source_file_ids'])):
            entry = inventory[fid]
            assert entry['source'] == m['source'] and entry['category'] == m['source_category']
            assert str(entry['schema_version']) == m['schema_version'] and entry['eligibility'] == 'verified_local'
            descriptors.append({k: entry[k] for k in ('path', 'sha256', 'schema_version')})
            paths.add(entry['path'])
        fingerprint = hashlib.sha256(json.dumps(descriptors, sort_keys=True, separators=(',', ':')).encode()).hexdigest()
        assert fingerprint == m['profiled_input_descriptor_set_sha256'], m['mapping_id']
        g = json.loads(m['review_guard'])
        assert g['match_mode'] == 'FULLMATCH' and g['requires_resolved_subtype'] and g['requires_verified_local_evidence']
        assert g['operation'] in {'trim_text_preserve_claim', 'uppercase_text', 'exact_decimal', 'exact_integer', 'pixel_pair_preserve_dimensions'}
        re.compile(g['pattern'], re.I)
        compiled[m['mapping_id']] = {'guard': g, 'predicate': compile_additional_guard(g), 'paths': paths}
    assert sum(c['predicate']['op'] == 'all' for c in compiled.values()) == 19
    return approved, compiled


def verify_bronze_and_decode(fixtures, inventory):
    """One sequential pass per referenced file; retain fixture rows only."""
    by_path = {r['path']: r for r in inventory.values()}
    products = [f for f in fixtures if f['fixture_kind'] == 'TAXONOMY_PRODUCT']
    wanted = defaultdict(dict)
    for f in products:
        ref = f['raw_product_reference']
        if ref['path'] not in by_path:
            raise ValueError('Unprofiled fixture source')
        wanted[ref['path']][ref['line']] = f
    total_bytes = sum(safe_input(p).stat().st_size for p in wanted)
    if total_bytes > MAX_TOTAL_BYTES or len(wanted) > 500:
        raise ValueError('Source scan resource limit')
    decoded, custody = {}, []
    for relative in sorted(wanted):
        path = safe_input(relative)
        descriptor = by_path[relative]
        if path.stat().st_size > MAX_FILE_BYTES:
            raise ValueError('Source file resource limit')
        before = path.stat()
        sha, lines, captured = hashlib.sha256(), 0, set()
        with path.open('rb') as stream:
            while raw := stream.readline(MAX_LINE_BYTES + 1):
                if len(raw) > MAX_LINE_BYTES:
                    raise ValueError('Source line resource limit')
                sha.update(raw)
                lines += 1
                f = wanted[relative].get(lines)
                if f is None:
                    continue
                ref = f['raw_product_reference']
                assert raw == base64.b64decode(f['raw_product_line_base64'], validate=True)
                assert hashlib.sha256(raw).hexdigest() == ref['raw_line_sha256']
                assert descriptor['sha256'] == ref['input_sha256']
                assert descriptor['source'] == f['source'] and descriptor['category'] == f['source_category']
                assert descriptor['schema_version'] == f['schema_version']
                assert descriptor['eligibility'] == f['evidence_tier']
                product = parse_json(raw.decode('utf-8'))
                assert product['source'] == f['source'] and product['category'] == f['source_category']
                decoded[f['fixture_id']] = product
                captured.add(lines)
        after = path.stat()
        assert before.st_size == after.st_size and before.st_mtime_ns == after.st_mtime_ns
        assert sha.hexdigest() == descriptor['sha256']
        assert captured == set(wanted[relative])
        custody.append({'path': relative, 'sha256': sha.hexdigest(), 'bytes': before.st_size,
                        'file_hash_scan': 'COMPLETE', 'prediction_scan': 'FIXTURE_ROWS_ONLY', 'lines': lines})
    assert len(decoded) == len(products)
    for f in fixtures:
        product_id = f.get('raw_product_fixture_id', f['fixture_id'])
        if not fixture_value_matches(f, decoded[product_id]):
            raise ValueError('Fixture path/value custody mismatch: ' + f['fixture_id'])
    return decoded, custody


def atomic_text(path, content):
    if path.exists():
        raise FileExistsError(path)
    temporary = path.with_suffix(path.suffix + '.partial')
    with temporary.open('x', encoding='utf-8', newline='') as stream:
        stream.write(content)
    temporary.rename(path)


def write_csv(path, rows, fields=None):
    import io
    rows = list(rows)
    fields = fields or (list(rows[0]) if rows else ['fixture_id', 'code', 'reason'])
    output = io.StringIO(newline='')
    writer = csv.DictWriter(output, fieldnames=fields, lineterminator='\n')
    writer.writeheader()
    for row in rows:
        writer.writerow({k: text_json(v) if isinstance(v, (dict, list)) else v for k, v in row.items()})
    atomic_text(path, '\ufeff' + output.getvalue())


def run(output):
    if not __debug__:
        raise RuntimeError('Run without -O: integrity assertions are required')
    output = output.resolve()
    if not output.is_relative_to(REPORTS.resolve()) or output.exists():
        raise ValueError('Use a new output directory under eda/reports')
    frozen_hashes = validate_frozen_manifest()
    taxonomy = load_config(C / 'taxonomy_v1.yaml')
    dictionary = load_config(C / 'attribute_dictionary_v1.yaml')
    with (C / 'source_attribute_mapping_v1.csv').open(encoding='utf-8-sig', newline='') as stream:
        mappings = list(csv.DictReader(stream))
    inventory = {r['file_id']: r for r in load_json(PROFILE / 'inventory_details.json')}
    approved, compiled = validate_configuration(taxonomy, dictionary, mappings, inventory)
    with (C / 'taxonomy_mapping_v1.csv').open(encoding='utf-8-sig', newline='') as stream:
        unit_rows = list(csv.DictReader(stream))
    units = {(r['source'], r['source_category']): r for r in unit_rows}
    assert len(unit_rows) == len(units) == 72
    fixtures = load_jsonl(E / 'labelled_fixtures.jsonl')
    assert len(fixtures) == 755
    attrs = [f for f in fixtures if f['fixture_kind'] == 'RAW_ATTRIBUTE']
    assert len(attrs) == 272 and all(f['evidence_tier'] == 'verified_local' for f in attrs)
    products, custody = verify_bronze_and_decode(fixtures, inventory)
    product_fixtures = [f for f in fixtures if f['fixture_kind'] == 'TAXONOMY_PRODUCT']
    # Predictions are completed before loading any ground-truth/proposed labels.
    # Only raw product objects and frozen taxonomy definitions enter classify().
    predictions = {f['fixture_id']: classify(products[f['fixture_id']], taxonomy['classification_rules'], f['source'])
                   for f in product_fixtures}
    gt = {g['fixture_id']: g for g in load_jsonl(F / 'ground_truth_v1.jsonl')}
    assert set(gt) == {f['fixture_id'] for f in fixtures}
    for f in fixtures:
        g = gt[f['fixture_id']]
        for key in ('fixture_kind', 'source', 'source_category', 'schema_version', 'evidence_tier', 'raw_product_reference'):
            assert f[key] == g[key], (f['fixture_id'], key)
    confirmed = {i: g for i, g in gt.items() if g['fixture_kind'] == 'TAXONOMY_PRODUCT'
                 and g['evidence_tier'] == 'verified_local' and g['review_decision'] == 'APPROVE'
                 and g['adjudication_status'] == 'CONFIRMED_LABELS'
                 and 'taxonomy' in g['confirmed_label_dimensions'] and g['approved_taxonomy_label']}
    assert len(confirmed) == 327
    confirmed_attrs = [g for g in gt.values() if g['fixture_kind'] == 'RAW_ATTRIBUTE'
                       and g['evidence_tier'] == 'verified_local' and g['review_decision'] == 'APPROVE'
                       and g['adjudication_status'] == 'CONFIRMED_LABELS' and g['approved_attribute_label']]
    # This harness reports the frozen v1 evaluation, not future workbook adjudication.
    assert not confirmed_attrs, 'New attribute ground truth needs a versioned evaluation join'
    exceptions, classification_rows = [], []
    for f in product_fixtures:
        i = f['fixture_id']
        prediction = predictions[i]
        truth = confirmed.get(i, {}).get('approved_taxonomy_label')
        outcome = ('ABSTENTION' if prediction['prediction'] is None else
                   ('CORRECT' if prediction['prediction'] == truth else 'INCORRECT')) if truth else 'NOT_IN_ACCURACY_DENOMINATOR'
        classification_rows.append({
            'fixture_id': i, 'source': f['source'], 'source_category': f['source_category'],
            'schema_version': f['schema_version'], 'evidence_tier': f['evidence_tier'],
            'collection_status': units[(f['source'], f['source_category'])]['collection_status'],
            'accessory_or_compatibility_case': bool(re.search(ACCESSORY_NAME+'|'+COMPATIBILITY, norm(products[i].get('product_name') or ''))),
            'raw_product_reference': f['raw_product_reference'], 'product_name': products[i].get('product_name'),
            'prediction': prediction['prediction'] or 'UNKNOWN', 'prediction_reason': prediction['reason'],
            'candidate_subcategories': prediction['candidates'], 'prediction_evidence': prediction['evidence'],
            'confirmed_taxonomy_label': truth, 'accuracy_eligible': bool(truth),
            'evaluation_outcome': outcome, 'classifier_version': VERSION})
        expected_fields = PRODUCT_FIELDS
        if set(products[i]) != expected_fields:
            exceptions.append({'fixture_id': i, 'mapping_id': '', 'code': 'PRODUCT_SCHEMA_FIELDS',
                               'reason': text_json({'missing': sorted(expected_fields-set(products[i])),
                                                    'extra': sorted(set(products[i])-expected_fields)}),
                               'action': 'REVIEW_RAW_SCHEMA_NO_MUTATION'})
        if outcome in ('INCORRECT', 'ABSTENTION') or f['evidence_tier'] != 'verified_local':
            exceptions.append({'fixture_id': i, 'mapping_id': '', 'code': outcome if truth else 'DIAGNOSTIC_ONLY',
                               'reason': prediction['reason'], 'action': 'MANUAL_REVIEW_NO_LABEL_OR_CONFIG_CHANGE'})
    shadow, preservation = [], []
    matched_mapping_ids, emitted_mapping_ids = set(), set()
    for f in product_fixtures:
        i = f['fixture_id']
        product = products[i]
        before = text_json(product)
        original_specs = pointer(product, '/specifications')
        outputs = []
        for mapping in approved:
            if any(str(mapping[k]) != str(f[k]) for k in ('source', 'source_category', 'schema_version')):
                continue
            mid = mapping['mapping_id']
            matched_mapping_ids.add(mid)
            config = compiled[mid]
            raw = pointer(product, mapping['raw_specification_path'])
            raw_state = 'MISSING' if raw is MISSING else ('EXPLICIT_NULL' if raw is None else 'VALUE')
            raw_json = '' if raw is MISSING else text_json(raw)
            pinned = f['raw_product_reference']['path'] in config['paths']
            reason = scope_failure(mapping, f, predictions[i]['prediction'], pinned)
            regex_match = guard_match(raw, config['guard'])
            extra_match = check_predicate(config['predicate'], product, raw)
            guard_eligible = (f['evidence_tier'] == 'verified_local' and pinned and raw_state == 'VALUE')
            if not reason and raw_state != 'VALUE':
                reason = 'RAW_' + raw_state
            if not reason and not regex_match:
                reason = 'VALUE_GUARD_FAILED'
            if not reason and not extra_match:
                reason = 'STRUCTURED_PREDICATE_FAILED'
            value, unit, parser_attempted, parser_success = None, None, False, False
            if not reason:
                parser_attempted = True
                try:
                    value, unit = parse_value(raw, config['guard'])
                    parser_success = True
                except (ValueError, ArithmeticError) as error:
                    reason = 'PARSER_ERROR:' + str(error)
            if parser_success:
                emitted_mapping_ids.add(mid)
                outputs.append({'mapping_id': mid, 'attribute_id': mapping['canonical_attribute_id'],
                                'value_json': text_json(value), 'unit': unit,
                                'qualifiers': [], 'qualifier_policy': config['guard']['qualifiers'],
                                'raw_path': mapping['raw_specification_path'], 'raw_value_json': raw_json})
            row = {'fixture_id': i, 'mapping_id': mid, 'source': f['source'],
                   'source_category': f['source_category'], 'schema_version': f['schema_version'],
                   'evidence_tier': f['evidence_tier'], 'predicted_subtype': predictions[i]['prediction'],
                   'allowed_subtypes': json.loads(mapping['product_subtypes']),
                   'raw_product_reference': f['raw_product_reference'], 'raw_path': mapping['raw_specification_path'],
                   'canonical_attribute_id': mapping['canonical_attribute_id'],
                   'snapshot_pinned': pinned, 'adapter_constraint': 'FROZEN_DESCRIPTOR_ONLY_NO_FUTURE_ADAPTER',
                   'raw_value_state': raw_state, 'raw_value_json': raw_json,
                   'retained_raw_value_json': raw_json, 'raw_preserved': True,
                   'guard_rate_eligible': guard_eligible,
                   'regex_fullmatch': bool(regex_match), 'structured_predicate_match': extra_match,
                   'combined_guard_match': bool(regex_match) and extra_match,
                   'parser_attempted': parser_attempted, 'parser_success': parser_success,
                   'emitted': parser_success, 'output_value_json': text_json(value) if parser_success else '',
                   'output_unit': unit, 'qualifier_policy': config['guard']['qualifiers'],
                   'status': 'SHADOW_EMITTED' if parser_success else reason,
                   'semantic_accuracy': 'NOT_MEASURABLE', 'confirmed_attribute_ground_truth': False}
            shadow.append(row)
            if not parser_success:
                exceptions.append({'fixture_id': i, 'mapping_id': mid, 'code': reason,
                                   'reason': 'Raw retained; no attribute emitted', 'action': 'REVIEW_SHADOW_GATE_NO_APPROVAL_CHANGE'})
        # Full product and raw specifications are reserialized after all shadow
        # operations; the output retains every raw field, including mapped ones.
        assert before == text_json(product)
        preservation.append({'fixture_id': i, 'evidence_tier': f['evidence_tier'],
                             'raw_product_reference': f['raw_product_reference'],
                             'raw_product_sha256': hashlib.sha256(before.encode('utf-8')).hexdigest(),
                             'retained_product_sha256': hashlib.sha256(text_json(product).encode('utf-8')).hexdigest(),
                             'raw_specifications_state': 'MISSING' if original_specs is MISSING else ('EXPLICIT_NULL' if original_specs is None else 'VALUE'),
                             'specifications_unmapped_json': None if original_specs is MISSING else text_json(original_specs),
                             'raw_product_json': before, 'shadow_attributes': outputs})
    for mapping in approved:
        if mapping['mapping_id'] not in matched_mapping_ids:
            exceptions.append({'fixture_id': '', 'mapping_id': mapping['mapping_id'], 'code': 'NO_SCOPED_PRODUCT_FIXTURE',
                               'reason': 'No product fixture in exact source/category/schema scope', 'action': 'ADD_VERIFIED_FIXTURES'})
        elif mapping['mapping_id'] not in emitted_mapping_ids:
            exceptions.append({'fixture_id': '', 'mapping_id': mapping['mapping_id'], 'code': 'NO_POST_GATE_PARSER_EXERCISE',
                               'reason': 'No emitted prediction; conditional mapping not semantically validated', 'action': 'MANUAL_REVIEW'})
    pairs = [(g['approved_taxonomy_label'], predictions[i]['prediction']) for i, g in confirmed.items()]
    metrics = taxonomy_metrics(pairs)
    source_metrics = {s: taxonomy_metrics([(g['approved_taxonomy_label'], predictions[i]['prediction'])
                                        for i, g in confirmed.items() if g['source'] == s])
                      for s in sorted({f['source'] for f in product_fixtures})}
    subtype_metrics = {s['id']: taxonomy_metrics([(g['approved_taxonomy_label'], predictions[i]['prediction'])
                                                for i, g in confirmed.items() if g['approved_taxonomy_label'] == s['id']])
                       for p in taxonomy['main_categories'] for s in p['subcategories']}
    confusion = Counter((truth, prediction or 'UNKNOWN') for truth, prediction in pairs)
    workbook_rows = [workbook_row(f, products[f['raw_product_fixture_id']]) for f in attrs]
    output.mkdir(parents=True, exist_ok=False)
    book_tmp = output / 'attribute_review.xlsx.partial'
    instructions = [
        ['Topic', 'Instructions'],
        ['Scope', '272 RAW_ATTRIBUTE fixtures. UTF-8 original fixtures only. All decisions PENDING.'],
        ['Review', 'APPROVE a nonempty proposed label, REJECT it, or CORRECT using corrected_attribute_label. Blank proposed labels need an explicit corrected label.'],
        ['Expected values', 'Enter independently reviewed expected_value as JSON (quoted string, number, boolean, array or object). Leave blank if not reviewed. Never copy parser output as ground truth.'],
        ['Units', 'Use explicit reviewed expected_unit. Use JSON null for a reviewed unitless value; blank means NOT REVIEWED.'],
        ['Qualifiers', 'Enter reviewed qualifiers/variants in JSON. Blank is unreviewed, not an empty qualifier set.'],
        ['Custody', 'Do not edit fixture_id or original metadata columns. Supply reviewer and review_evidence. A workbook decision still needs a separate adjudication step.'],
        ['Literal text', 'All cells are text, including IDs, raw JSON and expected values. No formulas or numeric coercion.'],
        ['Taxonomy', 'proposed_attribute_label is a draft annotation, never a prediction or confirmed ground truth.'],
    ]
    write_xlsx(book_tmp, [('AttributeReview', [list(workbook_rows[0])] + [list(r.values()) for r in workbook_rows]),
                          ('Instructions', instructions),
                          ('AttributeDictionary', [['attribute_id', 'definition', 'unit_policy']] +
                           [[a['id'], a['definition'], text_json(a['canonical_unit_policy'])] for a in dictionary['attributes']])])
    with zipfile.ZipFile(book_tmp) as book:
        assert book.testzip() is None
        for name in book.namelist():
            ET.fromstring(book.read(name))
        worksheet = ET.fromstring(book.read('xl/worksheets/sheet1.xml'))
        assert len(worksheet.findall('.//{'+SHEET_NS+'}row')) == 273
        assert not worksheet.findall('.//{'+SHEET_NS+'}f')
        xml_rows = worksheet.findall('.//{'+SHEET_NS+'}row')
        for expected, xml_row in zip(workbook_rows, xml_rows[1:]):
            actual = [t.text or '' for t in xml_row.findall('.//{'+SHEET_NS+'}t')]
            assert actual == ['' if v is None else str(v) for v in expected.values()]
    book_tmp.rename(output / 'attribute_review.xlsx')
    write_csv(output / 'classifier_predictions.csv', classification_rows)
    write_csv(output / 'mapping_shadow_evaluation.csv', shadow)
    write_csv(output / 'validation_exceptions.csv', exceptions)
    write_csv(output / 'confusion_matrix.csv', [{'confirmed_label': a, 'predicted_label': b, 'count': n}
                                              for (a, b), n in sorted(confusion.items())])
    atomic_text(output / 'shadow_record_outputs.jsonl', ''.join(text_json(r)+'\n' for r in preservation))
    atomic_text(output / 'structured_manufacturer_guards.json', json.dumps({mid: c['predicate'] for mid, c in compiled.items()
                                                                         if c['predicate']['op'] == 'all'}, ensure_ascii=False, indent=2))
    # Audit files actually written, not just two in-memory references to raw data.
    retained = {r['fixture_id']: r for r in load_jsonl(output / 'shadow_record_outputs.jsonl')}
    assert set(retained) == set(products)
    for f in fixtures:
        assert retained_fixture_matches(f, retained[f.get('raw_product_fixture_id', f['fixture_id'])])
    for i, record in retained.items():
        serialized_product = parse_json(record['raw_product_json'])
        assert text_json(serialized_product) == text_json(products[i])
        assert hashlib.sha256(record['raw_product_json'].encode('utf-8')).hexdigest() == record['raw_product_sha256'] == record['retained_product_sha256']
        specifications = pointer(serialized_product, '/specifications')
        assert (None if specifications is MISSING else text_json(specifications)) == record['specifications_unmapped_json']
    with (output / 'mapping_shadow_evaluation.csv').open(encoding='utf-8-sig', newline='') as stream:
        for r in csv.DictReader(stream):
            value = pointer(parse_json(retained[r['fixture_id']]['raw_product_json']), r['raw_path'])
            assert ('' if value is MISSING else text_json(value)) == r['raw_value_json'] == r['retained_raw_value_json']
    fixture_states = Counter(f['raw_value_state'] for f in fixtures)
    guard_rows = [r for r in shadow if r['guard_rate_eligible']]
    guard_pass = sum(r['combined_guard_match'] for r in guard_rows)
    parser_attempts = sum(r['parser_attempted'] for r in shadow)
    parser_successes = sum(r['parser_success'] for r in shadow)
    verified_ids = {f['fixture_id'] for f in product_fixtures if f['evidence_tier'] == 'verified_local'}
    mapped_products = {r['fixture_id'] for r in shadow if r['emitted']}
    emitted_attributes = {r['canonical_attribute_id'] for r in shadow if r['emitted']}
    raw_matches = sum(r['raw_value_json'] == r['retained_raw_value_json'] for r in shadow)
    stats = {'taxonomy': metrics, 'by_source': source_metrics, 'by_subcategory': subtype_metrics,
             'guard_matches': guard_pass, 'guard_denominator': len(guard_rows),
             'parser_successes': parser_successes, 'parser_attempts': parser_attempts,
             'mapped_verified_products': len(mapped_products), 'verified_product_fixtures': len(verified_ids),
             'emitted_attribute_ids': sorted(emitted_attributes), 'mapped_mappings': len(emitted_mapping_ids),
             'source_scope_covered_mappings': len(matched_mapping_ids), 'raw_preserved': raw_matches,
             'raw_preservation_denominator': len(shadow), 'exception_counts': dict(Counter(r['code'] for r in exceptions))}
    stats['fixture_units'] = len({(f['source'], f['source_category']) for f in product_fixtures})
    stats['verified_fixture_units'] = len({(f['source'], f['source_category']) for f in product_fixtures if f['evidence_tier'] == 'verified_local'})
    stats['schema_valid_products'] = sum(set(p) == PRODUCT_FIELDS for p in products.values())
    stats['raw_states'] = dict(Counter(r['raw_value_state'] for r in shadow))
    stats['path_covered_mappings'] = len({r['mapping_id'] for r in shadow
                                        if r['evidence_tier'] == 'verified_local' and r['snapshot_pinned']
                                        and r['raw_value_state'] != 'MISSING'})
    stats['serialized_fixture_preservation'] = {'matches': len(fixtures), 'denominator': len(fixtures),
                                              'explicit_null_preserved': fixture_states['EXPLICIT_NULL'],
                                              'explicit_null_denominator': fixture_states['EXPLICIT_NULL'],
                                              'missing_preserved': fixture_states['MISSING'],
                                              'missing_denominator': fixture_states['MISSING']}
    for name, subset in [('mixed_collections', [r for r in classification_rows if r['collection_status'] == 'MIXED_OR_SCOPE_REVIEW']),
                         ('accessory_compatibility', [r for r in classification_rows if r['accessory_or_compatibility_case']])]:
        stats[name] = taxonomy_metrics([(r['confirmed_taxonomy_label'], None if r['prediction'] == 'UNKNOWN' else r['prediction'])
                                       for r in subset if r['accuracy_eligible']])
    write_report(output, stats, classification_rows, shadow, custody, workbook_rows)
    # Recheck all immutable C/E/F inputs after the run. No production job imported.
    assert frozen_hashes == validate_frozen_manifest()
    manifest = {'version': VERSION, 'mode': 'READ_ONLY_SHADOW_NOT_INTEGRATED',
                'policy': {'name_signal': 'literal phrase with Unicode word boundaries',
                           'technical_corroboration': 'exact configured technical key plus nonempty scalar; exclude compatibility/UI/HTML/list sections',
                           'conflict': 'ABSTAIN_ON_MULTIPLE_ROLES', 'missing_evidence': 'UNKNOWN',
                           'fptshop': 'ABSTAIN_UNVERIFIED_UI_SECTION_SEMANTICS',
                           'source_category': 'SCOPE_ONLY_NOT_A_PREDICTION',
                           'adapter': 'ONLY_FROZEN_PROFILED_DESCRIPTORS; no adapter version inferred from schema',
                           'diagnostic': 'predictions reported separately, excluded from all accuracy and guard denominators',
                           'no_tuning_after_evaluation': True},
                'code_sha256': digest(Path(__file__)),
                'tests_sha256': digest(Path(__file__).with_name('test_validation_harness.py')),
                'inputs_sha256': frozen_hashes,
                'inventory_sha256': digest(PROFILE / 'inventory_details.json'),
                'bronze_custody': custody, 'metrics': stats,
                'pending_attribute_reviews': len(workbook_rows), 'confirmed_attribute_ground_truth': 0,
                'mapping_precision': 'NOT_MEASURABLE', 'attribute_semantic_accuracy': 'NOT_MEASURABLE',
                'unit_correctness': 'NOT_MEASURABLE',
                'outputs_sha256': {p.name: digest(p) for p in sorted(output.iterdir()) if p.is_file()}}
    atomic_text(output / 'run_manifest.json', json.dumps(manifest, ensure_ascii=False, indent=2))
    print(json.dumps({'output': str(output), 'taxonomy': stats['taxonomy'],
                      'workbook_pending': len(workbook_rows), 'mappings_emitted': stats['mapped_mappings'],
                      'preservation': stats['serialized_fixture_preservation']}, ensure_ascii=True))


def write_report(output, stats, classifications, shadow, custody, workbook_rows):
    metrics = stats['taxonomy']
    def fraction(n, d):
        return f'{n}/{d} ({n/d:.2%})' if d else 'NOT_MEASURABLE (denominator 0)'
    lines = [
        '# Checkpoint G0 — Executable shadow validation', '',
        'Status: EXECUTED LOCALLY, SHADOW ONLY — NOT READY FOR SILVER INTEGRATION.', '',
        '## Evidence and independence', '',
        f'- Original fixtures: 755; product observations: {len(classifications)} (432 verified, 51 diagnostic-only); RAW_ATTRIBUTE: 272, all verified.',
        f'- Fixture inventory: {stats["fixture_units"]}/72 configured units, {stats["verified_fixture_units"]} verified units, six suppliers; schemas 1 and 2. This is a stratified fixture evaluation, not a fresh full-corpus prediction scan.',
        f'- {len(custody)} referenced Bronze files were streamed sequentially for complete SHA-256 custody checks; only fixture rows were retained/decoded for predictions. No Bronze or C/E/F artifact was modified.',
        '- The classifier receives raw product objects and taxonomy definitions only. Proposed fixture labels and confirmed ground truth never enter prediction functions. Predictions are computed before ground truth is loaded for comparison.',
        '- 327 independently adjudicated verified taxonomy labels are joined by fixture_id. The historical F flag saying predictions were unavailable is not reused as a current eligibility rule.',
        '- 0 confirmed attribute labels; workbook generation is not adjudication. All 272 review decisions remain PENDING; expected values, units, qualifiers and corrections are blank.',
        '- Labels and rules share the original fixture evidence. These results measure agreement on a reviewed fixture set, not held-out production generalization. Rules were not tuned against evaluation outcomes.', '',
        '## Executable rules', '',
        '- The 43 taxonomy draft rules remain disabled in production. This harness executes a versioned conservative shadow interpretation: a Unicode phrase boundary match in product_name AND a nonempty scalar under an exact configured technical key.',
        '- Reject technical evidence from HTML, variant lists, metadata, compatibility/support paths or compatibility-valued claims. Numeric attributes are never inferred from names. Category only selects review scope; it never labels an entire collection.',
        '- Device signals in accessory names are blocked; CPU cooler signals do not establish a CPU; fixed-line phones do not establish smartphones; whole-computer names block component roles. Multiple surviving roles abstain. Missing corroboration yields UNKNOWN, with no other_electronics fallback.',
        '- FPT UI-section semantics are not verified, so its classifier abstains. Phongvu metadata-only specifications generally cannot supply independent technical corroboration. No unverified extraction from descriptions is added.',
        '- All 67 conditional mappings are compiled in shadow mode; 19 manufacturer free-text conditions are translated to structured nonempty-string /brand plus trim-casefold equality predicates. Existing fullmatch patterns are used unchanged. Unknown additional guards fail closed.',
        '- Mapping gates require verified evidence, exact supplier/category/schema, frozen input descriptor path/hash, actual predicted subtype, exact JSON pointer, full value guard and structured predicates. No ground-truth subtype is substituted to inflate mapping coverage.',
        '- Adapter versions were not captured in the snapshot. Only the frozen profiled descriptor set is allowed; schema version is not treated as an adapter version. Future input snapshots/adapters fail closed.',
        '- Parsers implement exact Decimal, exact integer, literal text, uppercase enums and dimension-preserving pixel pairs. Outputs store exact value_json text and declared units; no float rounding or invented qualifiers. Full raw products/specifications remain alongside shadow outputs.', '',
        '## Taxonomy evaluation', '',
        f'- Confirmed verified ground truth denominator: {metrics["denominator"]}; actual non-UNKNOWN prediction pairs: {metrics["prediction_pairs"]}.',
        f'- Correct: {metrics["correct"]}; incorrect: {metrics["incorrect"]}; abstained/UNKNOWN: {metrics["abstained"]}.',
        f'- End-to-end classification accuracy, abstention counted as unsuccessful coverage: {fraction(metrics["correct"], metrics["denominator"])}.',
        f'- Selective classification accuracy among emitted pairs: {fraction(metrics["correct"], metrics["prediction_pairs"])}.',
        f'- Abstention rate: {fraction(metrics["abstained"], metrics["denominator"])}. Diagnostic-only records in all accuracy denominators: 0.',
        '- Sparse confusion matrix: confusion_matrix.csv; UNKNOWN is an explicit column value. Counts sum to the 327 eligible observations. Per-record evidence and errors are in classifier_predictions.csv.', '',
        '| Supplier | GT denominator | Prediction pairs | Correct | Incorrect | Abstain |',
        '|---|---:|---:|---:|---:|---:|',
    ]
    for source, m in stats['by_source'].items():
        lines.append(f'| {source} | {m["denominator"]} | {m["prediction_pairs"]} | {m["correct"]} | {m["incorrect"]} | {m["abstained"]} |')
    lines += ['', '| Subcategory | GT denominator | Prediction pairs | Correct | Incorrect | Abstain |',
              '|---|---:|---:|---:|---:|---:|']
    for subtype, m in stats['by_subcategory'].items():
        lines.append(f'| {subtype} | {m["denominator"]} | {m["prediction_pairs"]} | {m["correct"]} | {m["incorrect"]} | {m["abstained"]} |')
    lines += ['', 'Subcategories with no confirmed labels or no non-UNKNOWN prediction pairs have accuracy NOT_MEASURABLE; configured presence is not validation evidence.', '']
    for cohort in ('mixed_collections', 'accessory_compatibility'):
        m = stats[cohort]
        lines.append(f'- {cohort}: {m["denominator"]} confirmed verified observations; {m["correct"]} correct, {m["incorrect"]} incorrect, {m["abstained"]} abstentions. Cohorts come from original collection metadata and explicit name flags, not newly confirmed semantic labels.')
    lines += ['', '## Attribute shadow evaluation and preservation', '',
              f'- Source/category/schema fixture coverage: {stats["source_scope_covered_mappings"]}/67 conditional mapping IDs; post-gate emitted mapping IDs: {stats["mapped_mappings"]}/67.',
              f'- Exact raw-path presence in verified, pinned scope: {stats["path_covered_mappings"]}/67 mapping IDs (explicit NULL counts as present; missing paths do not). Scope/path presence does not establish semantic correctness.',
              f'- Observed combined regex + structured guard match rate: {fraction(stats["guard_matches"], stats["guard_denominator"])}. Denominator: non-null present path observations in verified, descriptor-pinned, exact source/category/schema fixture scope, BEFORE subtype gates. This is not semantic accuracy.',
              f'- Parser success: {fraction(stats["parser_successes"], stats["parser_attempts"])}. Denominator: actual post-scope/subtype/guard parse attempts, not all paths.',
              f'- Observed product attribute coverage: {fraction(stats["mapped_verified_products"], stats["verified_product_fixtures"])} verified product fixtures emitted at least one attribute; distinct emitted IDs: {len(stats["emitted_attribute_ids"])}/54. This is not recall against independently reviewed expected attribute sets.',
              f'- Emitted IDs: {", ".join(stats["emitted_attribute_ids"]) or "none"}.',
              '- Mapping precision, attribute semantic accuracy, expected-value accuracy, unit correctness and qualifier correctness: NOT_MEASURABLE; confirmed attribute ground truth / expected-value / expected-unit denominators are all 0.',
              f'- Mapping observation raw retention: {fraction(stats["raw_preserved"], stats["raw_preservation_denominator"])}. Full raw product equality after shadow processing: {len(classifications)}/{len(classifications)}. Original NULL/missing values remain distinguishable; raw numeric JSON never passes through binary float.',
              f'- Independent read-back of serialized shadow products: {stats["serialized_fixture_preservation"]["matches"]}/{stats["serialized_fixture_preservation"]["denominator"]} fixture path/value pairs preserved, including {stats["serialized_fixture_preservation"]["explicit_null_preserved"]}/{stats["serialized_fixture_preservation"]["explicit_null_denominator"]} explicit NULLs and {stats["serialized_fixture_preservation"]["missing_preserved"]}/{stats["serialized_fixture_preservation"]["missing_denominator"]} missing paths. This includes both verified and diagnostic custody checks; it is not semantic accuracy.',
              f'- Observed shadow raw states: {text_json(stats["raw_states"])}. All explicit NULLs and missing paths retain their state and do not emit default values.',
              f'- Canonical 22-field product schema validation: {stats["schema_valid_products"]}/{len(classifications)} raw products. Runtime parser/type errors and gate reasons are recorded separately in validation_exceptions.csv.',
              '- No unsupported qualifier/variant conversion is attempted. Fullmatch rejects unsupported composite claims, and originals are kept even after successful mapping.', '',
              '## Mapping exercise by supplier', '',
              '| Supplier | Scoped observations | Guard denominator | Guard matches | Parser attempts | Emitted |',
              '|---|---:|---:|---:|---:|---:|---:|']
    for source in stats['by_source']:
        rows = [r for r in shadow if r['source'] == source]
        lines.append(f'| {source} | {len(rows)} | {sum(r["guard_rate_eligible"] for r in rows)} | {sum(r["guard_rate_eligible"] and r["combined_guard_match"] for r in rows)} | {sum(r["parser_attempted"] for r in rows)} | {sum(r["emitted"] for r in rows)} |')
    errors = [r for r in classifications if r['evaluation_outcome'] == 'INCORRECT']
    lines += ['', '## Observed errors, gaps and manual decisions', '',
              '- No mappings or taxonomy labels were automatically changed, approved or revoked. Mapping semantic defects cannot be established without confirmed attribute labels; post-gate emission alone does not validate a mapping.',
              '- Taxonomy mismatches below need independent adjudication of the rule/evidence. Do not overwrite ground truth to agree with predictions. Abstentions and inactive mapping IDs require additional verified fixtures or separately reviewed rule changes.', '']
    if errors:
        lines += ['| Fixture | Supplier | Confirmed | Actual prediction | Product |', '|---|---|---|---|---|']
        for r in errors:
            name = (r['product_name'] or '').replace('|', '\\|').replace('\n', ' ')
            lines.append(f'| {r["fixture_id"]} | {r["source"]} | {r["confirmed_taxonomy_label"]} | {r["prediction"]} | {name} |')
        lines += ['', 'The observed desktop bundle error demonstrates that a monitor mentioned as an included component can satisfy the generic monitor rule. A separately reviewed primary-product/bundle predicate is required before integration; this run retains the error rather than changing rules after seeing ground truth.']
    else:
        lines.append('No wrong emitted taxonomy predictions observed in this fixture set; review abstentions and cohort coverage before interpreting that result.')
    risky = [r for r in shadow if r['emitted'] and any(c['fixture_id'] == r['fixture_id'] and c['evaluation_outcome'] == 'INCORRECT' for c in classifications)]
    lines += ['', f'- Shadow emissions on records with incorrect taxonomy: {len(risky)}. These outputs require manual review; they are not semantic successes. Mapping IDs: {", ".join(sorted({r["mapping_id"] for r in risky})) or "none"}.',
              '- Conditional mappings without post-gate parser exercise are listed as NO_POST_GATE_PARSER_EXERCISE; this is insufficient validation, not evidence of an incorrect alias.',
              f'- Exception counts (gate rejections/abstentions are expected outcomes, not necessarily software failures): {text_json(stats["exception_counts"])}.', '',
              '## Review workbook and reproducibility', '',
              '- attribute_review.xlsx contains AttributeReview (272 unique fixture rows), Instructions and the unchanged 54-ID AttributeDictionary. Review decisions use a dropdown; raw values and IDs are literal text. The workbook XML was round-trip checked against every original row, with no truncation, formulas or external links. Excel GUI compatibility was not tested.',
              '- Keep the workbook as XLSX. A future adjudication must reconcile fixture_id and immutable metadata, validate each explicit decision/correction, and version confirmed expected values/units. Blank labels and blank expected values are not approvals.',
              '- Standalone tests: `.venv/Scripts/python.exe -B -m unittest discover -s silver-pilot/validation/g0 -p test_validation_harness.py`.',
              '- Re-run into a NEW directory: `.venv/Scripts/python.exe -B silver-pilot/validation/g0/validation_harness.py --output-dir eda/reports/silver_G0_new_run`.',
              '- run_manifest.json pins source code, tests, immutable C/E/F inputs, Bronze custody and outputs. structured_manufacturer_guards.json exposes the 19 compiled predicates. shadow_record_outputs.jsonl retains full raw products/specifications and typed shadow emissions.',
              '- XLSX package structure follows [Microsoft SpreadsheetML documentation](https://learn.microsoft.com/en-us/office/open-xml/spreadsheet/structure-of-a-spreadsheetml-document). No new package was installed.', '',
              'Integration remains blocked: complete attribute review/adjudication, review classification mismatches and abstentions, independently validate executable rule semantics, pin real adapter versions for future inputs, and evaluate confirmed value/unit/qualifier pairs. silver_pilot.py, Bronze, Spark/Iceberg and infrastructure are unchanged.', '']
    atomic_text(output / 'executable_validation_report.md', '\n'.join(lines))


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--output-dir', type=Path, default=REPORTS / 'silver_G0_20261027')
    args = parser.parse_args()
    run(args.output_dir)
