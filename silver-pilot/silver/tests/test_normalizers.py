"""Assert-based tests for the Silver MVP normalizers.

Run with::

    python silver-pilot/silver/tests/test_normalizers.py

Every assertion states the expected behaviour of one grammar or one mapping
rule. A test failure names the exact expectation that broke, so a regression
is readable without a debugger.

The tests are deliberately free of a test framework dependency: they run on a
bare Python 3.10+ install.
"""
from __future__ import annotations

import sys
from decimal import Decimal
from pathlib import Path

SILVER_ROOT = Path(__file__).resolve().parents[1]
REPO_ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(SILVER_ROOT))

from normalizers.common import value_parser as vp          # noqa: E402
from normalizers.common import unit_normalizer as un       # noqa: E402
from normalizers.common.quality_validator import (          # noqa: E402
    detect_conflicts, detect_duplicates, validate_value)
from normalizers.common.dictionary_adapter import load_dictionary  # noqa: E402
from normalizers.common.normalization_engine import (      # noqa: E402
    normalize_record, register)

_FAILURES = []
_PASSED = 0


def check(name, condition, detail=''):
    global _PASSED
    if condition:
        _PASSED += 1
    else:
        _FAILURES.append('%s%s' % (name, (': ' + detail) if detail else ''))


def eq(name, actual, expected):
    check(name, actual == expected, 'expected %r, got %r' % (expected, actual))


# --------------------------------------------------------------------------
# value_parser: RAM grammars
# --------------------------------------------------------------------------
def test_ram_grammars():
    b = vp.module_bundle('4 khe (Tối đa 256GB) DDR5')
    eq('ram.supported_max.slot_count', b.slot_count, 4)
    eq('ram.supported_max.max_gb', b.supported_max_gb, Decimal('256'))
    eq('ram.supported_max.technology', b.technology, 'DDR5')
    eq('ram.supported_max.installed', b.installed_capacity_gb, None)

    b = vp.module_bundle('2 Khe DDR4 Tối đa 64GB')
    eq('ram.supported_max.tech_before', b.technology, 'DDR4')
    eq('ram.supported_max.max_before', b.supported_max_gb, Decimal('64'))

    b = vp.module_bundle('2 (max 64GB)')
    eq('ram.supported_max.no_tech', b.technology, None)
    eq('ram.supported_max.slot_only', b.slot_count, 2)

    b = vp.module_bundle('2 x 8GB DDR4 3200Mhz')
    eq('ram.kit.module_count', b.module_count, 2)
    eq('ram.kit.per_module', b.capacity_per_module_gb, Decimal('8'))
    eq('ram.kit.installed', b.installed_capacity_gb, Decimal('16'))
    eq('ram.kit.technology', b.technology, 'DDR4')
    eq('ram.kit.frequency', b.frequency_mhz, Decimal('3200'))

    b = vp.module_bundle('16GB DDR5')
    eq('ram.plain.installed', b.installed_capacity_gb, Decimal('16'))
    eq('ram.plain.technology', b.technology, 'DDR5')
    eq('ram.plain.module_count', b.module_count, None)

    b = vp.module_bundle('48GB LPDDR5X')
    eq('ram.plain.lpddr', b.technology, 'LPDDR5X')

    b = vp.installed_kit('32GB (2 x 16GB)')
    eq('ram.installed_kit.count', b.module_count, 2)
    eq('ram.installed_kit.per', b.capacity_per_module_gb, Decimal('16'))
    eq('ram.installed_kit.total', b.installed_capacity_gb, Decimal('32'))

    eq('ram.installed_kit.mismatch',
       vp.installed_kit('32GB (2 x 8GB)'), None)


def test_ram_product_strings():
    b = vp.installed_kit('RAM PC VSP DDR4 3200MHZ 8GB (1*8GB)')
    check('ram.product_string.parses', b is not None)
    if b:
        eq('ram.product_string.installed', b.installed_capacity_gb, Decimal('8'))
        eq('ram.product_string.technology', b.technology, 'DDR4')
        eq('ram.product_string.frequency', b.frequency_mhz, Decimal('3200'))

    b = vp.installed_kit('Ram PC Kingston Fury DDR5 5600MHz 32GB (2*16)')
    check('ram.product_string.no_unit_bracket', b is not None)
    if b:
        eq('ram.product_string.total', b.installed_capacity_gb, Decimal('32'))
        eq('ram.product_string.module_count', b.module_count, 2)


# --------------------------------------------------------------------------
# value_parser: other grammars
# --------------------------------------------------------------------------
def test_resolution():
    r = vp.resolution('FHD (1920x1080)')
    eq('resolution.fhd.width', r.width_px, 1920)
    eq('resolution.fhd.height', r.height_px, 1080)
    eq('resolution.fhd.label', r.label, 'FHD')

    r = vp.resolution('2560 x 1440 (WQHD)')
    eq('resolution.wqhd.width', r.width_px, 2560)
    eq('resolution.wqhd.label', r.label, 'WQHD')

    r = vp.resolution('1920x1080')
    eq('resolution.bare.width', r.width_px, 1920)
    eq('resolution.bare.label', r.label, None)


def test_storage_and_psu():
    c = vp.storage_claim('Ổ cứng SSD Transcend 110S NVMe PCIe Gen3 x4 256GB')
    eq('storage.device_type', c.device_type, 'SSD')
    eq('storage.capacity', c.capacity_gb, Decimal('256'))
    eq('storage.protocol', c.protocol, 'NVMe')

    c = vp.storage_claim('1TB')
    eq('storage.tb_in_gb', c.capacity_gb, Decimal('1000'))
    eq('storage.tb_no_type', c.device_type, None)

    p = vp.psu_rating('Nguồn máy tính MSI Mag A750BN PCIe5 III 750W (80 Plus Bronze)')
    eq('psu.watts', p.watts, Decimal('750'))
    eq('psu.efficiency', p.efficiency_claim, '80 Plus Bronze')


def test_vendors_and_ranges():
    eq('cpu_vendor.amd', vp.cpu_vendor('RYZEN 3 4300G').vendor, 'AMD')
    eq('gpu_vendor.nvidia',
       vp.gpu_vendor('VGA MSI GeForce RTX 5070 12GB VENTUS 2X OC').vendor,
       'NVIDIA')

    r = vp.range_value('48 to 300Hz')
    eq('range.lo', r.lo, Decimal('48'))
    eq('range.hi', r.hi, Decimal('300'))
    eq('range.unit', r.unit, 'Hz')


def test_number_and_qualifier():
    m = vp.measurement('0.5ms (GtG, Min.)', 'ms')
    eq('measurement.number', m.number, Decimal('0.5'))
    eq('measurement.qualifier', m.qualifier, 'GtG, Min.')

    m = vp.measurement('8 Cổng', 'Cổng|cổng|ports?')
    eq('measurement.port_count', m.number, Decimal('8'))

    eq('number.none', vp.number('abc'), None)
    eq('number.thousands', vp.number('25.600'), Decimal('25600'))


def test_description_cleaning():
    raw = '<p>CPU: Intel Core i5</p><p>RAM: 16GB<br/>DDR5</p>&nbsp;'
    eq('description.clean_html', vp.clean_description(raw),
       'CPU: Intel Core i5\nRAM: 16GB\nDDR5')
    eq('description.null', vp.clean_description(None), None)
    eq('description.plain_text', vp.clean_description('  Plain   text  '),
       'Plain text')


# --------------------------------------------------------------------------
# unit_normalizer
# --------------------------------------------------------------------------
def test_units():
    eq('unit.nits_to_cd_m2', un.normalize('250', 'Nits', 'cd/m2')[0], Decimal('250'))
    eq('unit.tb_to_gb', un.normalize('1', 'TB', 'GB')[0], Decimal('1000'))
    eq('unit.kg_to_g', un.normalize('500', 'g', 'kg')[0], Decimal('0.5'))
    eq('unit.port_count', un.normalize('8', 'Cổng', 'count')[0], Decimal('8'))
    eq('unit.unknown', un.normalize('1', 'furlong', 'count'), None)
    eq('unit.cross_dimension', un.normalize('2', 'GHz', 'MHz'), None)
    eq('unit.original_kept', un.normalize('1', 'TB', 'GB')[2], 'TB')


# --------------------------------------------------------------------------
# quality validator
# --------------------------------------------------------------------------
def test_validator():
    dictionary = load_dictionary()
    check('dictionary.resolved', dictionary.resolved())

    status, issues = validate_value(
        attribute_id='display.size_inches', value=Decimal('24.5'), unit='inch',
        dictionary=dictionary, subcategory='monitors', raw_value='24.5 inch')
    eq('validator.monitor_size_status', status, 'PASS')

    status, _ = validate_value(
        attribute_id='mouse.sensor_dpi', value=Decimal('12000'), unit='dpi',
        dictionary=dictionary, subcategory='monitors', raw_value='12000')
    eq('validator.scope_excluded', status, 'UNRESOLVED')

    status, _ = validate_value(
        attribute_id='manufacturer.brand', value='Dareu', unit=None,
        dictionary=dictionary, subcategory=None, raw_value='Dareu')
    eq('validator.universal_brand_without_subtype', status, 'PASS')

    status, _ = validate_value(
        attribute_id='mouse.sensor_dpi', value=Decimal('12000'), unit='dpi',
        dictionary=dictionary, subcategory=None, raw_value='12000')
    eq('validator.scoped_attribute_without_subtype', status, 'UNRESOLVED')

    status, _ = validate_value(
        attribute_id='display.size_inches', value=Decimal('9999'), unit='inch',
        dictionary=dictionary, subcategory='monitors', raw_value='9999 inch')
    eq('validator.out_of_range', status, 'REJECT')

    status, _ = validate_value(
        attribute_id='display.size_inches', value='not a number', unit='inch',
        dictionary=dictionary, subcategory='monitors', raw_value='x')
    eq('validator.type_mismatch', status, 'REJECT')

    status, _ = validate_value(
        attribute_id='nope.not_real', value='x', unit=None,
        dictionary=dictionary, subcategory='monitors', raw_value='x')
    eq('validator.unknown_key', status, 'REJECT')


def test_conflict_detection():
    same = {
        'storage.capacity_gb': [
            {'number_value': Decimal('256'), 'text_value': None,
             'raw_value': '256GB', 'raw_path': '/a'},
            {'number_value': Decimal('256'), 'text_value': None,
             'raw_value': 'SSD 256GB M2 PCIe', 'raw_path': '/b'},
        ],
    }
    eq('conflict.same_value_not_a_conflict', detect_conflicts(same), [])

    differing = {
        'cpu.model': [
            {'number_value': None, 'text_value': 'Intel Core i3-12100F',
             'raw_value': 'Intel Core i3-12100F', 'raw_path': '/a'},
            {'number_value': None, 'text_value': 'Intel Core i5-12400F',
             'raw_value': 'Intel Core i5-12400F', 'raw_path': '/b'},
        ],
    }
    eq('conflict.different_values_conflict', len(detect_conflicts(differing)), 1)

    duplicates = {
        'display.size_inches': [
            {'number_value': Decimal('24'), 'text_value': None,
             'raw_value': '24 inch', 'raw_path': '/a'},
            {'number_value': Decimal('24'), 'text_value': None,
             'raw_value': '24 inch', 'raw_path': '/a'},
        ],
    }
    eq('duplicate.same_path_counted', len(detect_duplicates(duplicates)), 1)


# --------------------------------------------------------------------------
# engine + source mappings, on real records
# --------------------------------------------------------------------------
def _latest(source, category):
    import glob
    files = sorted(glob.glob(str(REPO_ROOT / 'data' / 'processed' / source /
                                 'ingest_date=*' / 'batch=*' /
                                 ('products_%s.json' % category))),
                   key=lambda p: p)
    return files[-1] if files else None


def _records(path, limit=None):
    import json
    out = []
    if not path:
        return out
    with open(path, encoding='utf-8') as handle:
        for line in handle:
            line = line.strip()
            if not line:
                continue
            out.append(json.loads(line))
            if limit and len(out) >= limit:
                break
    return out


def test_engine_end_to_end():
    from normalizers.hoanghamobile import mapping as hh
    from normalizers.thuancomputer import mapping as tc
    from normalizers.phucanh import mapping as pa
    from normalizers.cellphones import mapping as cp
    from normalizers.phongvu import mapping as pv
    from normalizers.fptshop import mapping as fs
    register('hoanghamobile', hh.register_source())
    register('thuancomputer', tc.register_source())
    register('phucanh', pa.register_source())
    register('cellphones', cp.register_source())
    register('phongvu', pv.register_source())
    register('fptshop', fs.register_source())

    cases = [
        ('hoanghamobile', 'computer_monitors'),
        ('thuancomputer', 'motherboards'),
        ('phucanh', 'networking_devices'),
        ('cellphones', 'desktop_computers'),
        ('phongvu', 'pc_components'),
        ('fptshop', 'gaming_devices'),
    ]
    for source, category in cases:
        records = _records(_latest(source, category), limit=40)
        check('engine.%s.has_records' % source, bool(records),
              'no records for %s/%s' % (source, category))
        for record in records:
            result = normalize_record(record)
            check('engine.%s.no_crash' % source, result is not None)
            check('engine.%s.observation_id' % source,
                  bool(result.observation_id))
            # The raw specification map is never dropped: it sits inside the
            # SPEC struct that the v2 publication contract requires.
            payload = result.as_dict()
            check('engine.%s.unmapped_present' % source,
                  '/specifications' in
                  payload['product']['specifications']['unmapped'])

    # FPT Shop must abstain on gaming-specific attributes, while preserving
    # the validated universal brand claim.
    records = _records(_latest('fptshop', 'gaming_devices'), limit=20)
    for record in records:
        result = normalize_record(record)
        check('fptshop.no_gaming_attributes',
              set(result.attributes) <= {'manufacturer.brand'})
        check('fptshop.reports_unresolved', bool(result.unresolved))


def test_extended_monitor_mapping():
    from normalizers.hoanghamobile import mapping as hh
    register('hoanghamobile', hh.register_source())
    record = {
        'source': 'hoanghamobile',
        'marketplace': 'VN',
        'category': 'computer_monitors',
        'item_id': 'synthetic-monitor',
        'brand': 'Dell',
        'product_name': 'M\u00e0n h\u00ecnh Dell 24 inch',
        'specifications': {
            '\u0110\u1ed9 s\u00e1ng': '250 Nits',
            'Th\u1eddi gian ph\u1ea3n h\u1ed3i': '1ms',
            'T\u1ef7 l\u1ec7 khung h\u00ecnh': '16:9',
            'C\u1ed5ng k\u1ebft n\u1ed1i': 'HDMI, DisplayPort',
            'Kh\u1ea3 n\u0103ng hi\u1ec3n th\u1ecb m\u00e0u s\u1eafc': '100% sRGB',
        },
        'description': None,
    }
    result = normalize_record(record)
    for attribute_id in (
        'display.brightness', 'display.response_time',
        'display.aspect_ratio', 'connectivity.interfaces',
        'display.color_gamut_standard',
    ):
        check('hoanghamobile.extended.%s' % attribute_id,
              attribute_id in result.attributes)


def test_subtype_gating():
    from normalizers.cellphones import mapping as cp
    register('cellphones', cp.register_source())
    records = _records(_latest('cellphones', 'desktop_computers'), limit=30)
    for record in records:
        result = normalize_record(record)
        subcategory = result.subtype.get('subcategory')
        if subcategory in ('desktop_pcs', 'all_in_one_pcs', 'mini_pcs'):
            continue
        # A non-computer subtype must not carry computer-only attributes.
        for attribute_id in result.attributes:
            check('gating.no_computer_attribute',
                  attribute_id not in ('cpu.model', 'gpu.model',
                                       'memory.installed_capacity_gb',
                                       'storage.capacity_gb'),
                  '%s on subtype %s' % (attribute_id, subcategory))


def test_spark_contract_shape():
    """The output must match the v2 publication contract before publishing.

    ``spark_schema.py`` defines SPEC as {attributes, unmapped} and ATOMIC as
    a fixed field list. If the shape drifts, ``from_json`` in the
    publication step silently produces nulls and the raw evidence is lost
    with no error. This test is the guard.
    """
    from normalizers.hoanghamobile import mapping as hh
    register('hoanghamobile', hh.register_source())
    records = _records(_latest('hoanghamobile', 'computer_monitors'), limit=5)
    check('contract.has_records', bool(records))

    atomic_fields = {
        'text_value', 'number_value', 'boolean_value', 'unit', 'qualifier',
        'raw_value', 'raw_path', 'original_unit', 'relationship_id',
        'mapping_id', 'observation_id', 'source', 'source_category',
        'schema_version', 'input_sha256',
    }

    for record in records:
        payload = normalize_record(record).as_dict()
        product = payload['product']
        spec = product['specifications']
        eq('contract.spec_keys', set(spec.keys()), {'attributes', 'unmapped'})
        check('contract.unmapped_is_map',
              isinstance(spec['unmapped'], dict))
        check('contract.attributes_is_map',
              isinstance(spec['attributes'], dict))
        for attribute_id, values in spec['attributes'].items():
            for value in values:
                missing = atomic_fields - set(value.keys())
                eq('contract.atomic_fields.%s' % attribute_id, missing, set())
                # A number_value must be a number or null, never a string.
                if value.get('number_value') is not None:
                    check('contract.number_is_numeric',
                          isinstance(value['number_value'], (int, float))
                          or hasattr(value['number_value'], 'as_tuple'),
                          'number_value is %r' % type(value['number_value']))
                # Every value must keep its raw evidence.
                check('contract.raw_retained',
                      value.get('raw_value') is not None
                      and value.get('raw_path') is not None)


def main():
    tests = [
        test_ram_grammars,
        test_ram_product_strings,
        test_resolution,
        test_storage_and_psu,
        test_vendors_and_ranges,
        test_number_and_qualifier,
        test_units,
        test_validator,
        test_conflict_detection,
        test_engine_end_to_end,
        test_subtype_gating,
        test_spark_contract_shape,
    ]
    for test in tests:
        try:
            test()
        except Exception as exc:  # a raising test is a failing test
            _FAILURES.append('%s raised %s: %s'
                             % (test.__name__, type(exc).__name__, exc))
    print('checks passed: %d' % _PASSED)
    if _FAILURES:
        print('FAILURES (%d):' % len(_FAILURES))
        for failure in _FAILURES:
            print('  - %s' % failure)
        return 1
    print('ALL TESTS PASSED')
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
