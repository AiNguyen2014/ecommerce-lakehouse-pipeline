"""Independent synthetic contracts; no benchmark labels are used to build rules."""
import io
import unittest
import zipfile
import xml.etree.ElementTree as ET
from decimal import Decimal

import validation_harness as h


class Contracts(unittest.TestCase):
    def test_pointer_missing_null_and_escaped_key(self):
        self.assertIs(h.pointer({'x': None}, '/missing'), h.MISSING)
        self.assertIsNone(h.pointer({'x': None}, '/x'))
        self.assertEqual(h.pointer({'a/b': {'~': 0}}, '/a~1b/~0'), 0)

    def test_structured_brand_predicate(self):
        guard = {'id': 'manufacturer_label_corroborated_by_brand',
                 'additional_guard': h.BRAND_DESCRIPTION}
        predicate = h.compile_additional_guard(guard)
        self.assertTrue(h.check_predicate(predicate, {'brand': '  ACME '}, 'acme'))
        for brand in (None, '', 1, True, 'different'):
            self.assertFalse(h.check_predicate(predicate, {'brand': brand}, 'Acme'))
        with self.assertRaises(ValueError):
            h.compile_additional_guard({'additional_guard': 'guess from product name'})

    def test_numeric_parser_precision_and_rejection(self):
        g = {'pattern': r'(?P<number>[0-9]+(?:\.[0-9]+)?)\s*Hz',
             'operation': 'exact_decimal', 'unit': 'Hz'}
        self.assertEqual(h.parse_value('120.000001 Hz', g)[0], Decimal('120.000001'))
        for value in (None, True, [], 'up to 120 Hz', '120 / 144 Hz'):
            self.assertIsNone(h.guard_match(value, g))

    def test_source_schema_subtype_and_diagnostic_gates(self):
        m = {'source': 's', 'source_category': 'mixed', 'schema_version': '2',
             'product_subtypes': '["monitors"]'}
        f = {'source': 's', 'source_category': 'mixed', 'schema_version': 2,
             'evidence_tier': 'verified_local'}
        self.assertEqual(h.scope_failure(m, f, 'monitors', True), '')
        self.assertEqual(h.scope_failure(m, f, 'laptops', True), 'SUBTYPE_GATE')
        self.assertEqual(h.scope_failure(m, f, 'monitors', False), 'UNPINNED_INPUT_OR_ADAPTER')
        self.assertEqual(h.scope_failure(m, dict(f, schema_version=3), 'monitors', True), 'SOURCE_SCOPE')
        self.assertEqual(h.scope_failure(m, dict(f, evidence_tier='incident_affected'), 'monitors', True), 'DIAGNOSTIC_ONLY')

    def test_classifier_accessories_and_context_only(self):
        rules = [{'target_subcategory': 'laptops', 'product_name_any': ['laptop'],
                  'independent_spec_key_candidates': ['CPU']},
                 {'target_subcategory': 'computer_accessories', 'product_name_any': ['laptop bag'],
                  'independent_spec_key_candidates': ['Material']},
                 {'target_subcategory': 'monitors', 'product_name_any': ['monitor'],
                  'independent_spec_key_candidates': ['Resolution']}]
        self.assertEqual(h.classify({'product_name': 'Laptop Acme', 'specifications': {'CPU': 'Core i7'}}, rules)['prediction'], 'laptops')
        self.assertEqual(h.classify({'product_name': 'Laptop bag Acme', 'specifications': {'CPU': 'Compatible Core i7', 'Material': 'nylon'}}, rules)['prediction'], 'computer_accessories')
        self.assertIsNone(h.classify({'product_name': 'Monitor arm for 32 inch monitor', 'specifications': {'Resolution': '1920x1080'}}, rules)['prediction'])
        self.assertIsNone(h.classify({'product_name': 'Unknown', 'category': 'laptops', 'specifications': {'CPU': 'Core i7'}}, rules)['prediction'])
        self.assertIsNone(h.classify({'product_name': 'Laptop monitor bundle', 'specifications': {'CPU': 'Core i7', 'Resolution': '1920x1080'}}, rules)['prediction'])

    def test_workbook_text_roundtrip_and_pending(self):
        b = io.BytesIO()
        h.write_xlsx(b, [('AttributeReview', [['fixture_id', 'raw_value', 'reviewer_decision', 'expected_value'],
                                           ['0001', '=HYPERLINK("bad") Tiếng Việt', 'PENDING', '']])])
        with zipfile.ZipFile(b) as z:
            root = ET.fromstring(z.read('xl/worksheets/sheet1.xml'))
            ns = {'s': h.SHEET_NS}
            self.assertFalse(root.findall('.//s:f', ns))
            texts = [n.text or '' for n in root.findall('.//s:t', ns)]
            self.assertIn('0001', texts)
            self.assertIn('=HYPERLINK("bad") Tiếng Việt', texts)
            self.assertIn('PENDING', texts)

    def test_metrics_abstention_is_not_a_success(self):
        result = h.taxonomy_metrics([('laptops', 'laptops'), ('monitors', 'laptops'), ('cpus', None)])
        self.assertEqual(result['denominator'], 3)
        self.assertEqual(result['correct'], 1)
        self.assertEqual(result['incorrect'], 1)
        self.assertEqual(result['abstained'], 1)
        self.assertAlmostEqual(result['classification_accuracy'], 1/3)
        self.assertEqual(h.taxonomy_metrics([])['classification_accuracy'], 'NOT_MEASURABLE')
        self.assertEqual(h.taxonomy_metrics([('laptops', None)])['classification_accuracy'], 'NOT_MEASURABLE')

    def test_preservation_distinguishes_null_missing_and_numeric_string(self):
        product = {'specifications': {'null': None, 'number': Decimal('1.000001'), 'string': '1.000001'}}
        for key, state, raw_json in [('null', 'EXPLICIT_NULL', 'null'), ('absent', 'MISSING', None),
                                     ('number', 'VALUE', '1.000001'), ('string', 'VALUE', '"1.000001"')]:
            fixture = {'raw_specification_path': '/specifications/'+key,
                       'raw_value_state': state, 'raw_value_json': raw_json}
            self.assertTrue(h.fixture_value_matches(fixture, product))
        self.assertFalse(h.fixture_value_matches(dict(fixture, raw_value_json='1.000001'), product))

    def test_workbook_row_does_not_use_mapping_expected_values(self):
        fixture = {'fixture_id': 'attribute-1', 'source': 's', 'source_category': 'c',
                   'schema_version': 2, 'evidence_tier': 'verified_local', 'product_identity': {},
                   'raw_product_reference': {'path': 'raw.json', 'line': 1},
                   'raw_specification_path': '/specifications/X', 'raw_value_state': 'VALUE',
                   'raw_value_json': '"001.20"', 'proposed_attribute_label': 'display.size',
                   'proposal_reason': 'draft only'}
        row = h.workbook_row(fixture, {'product_name': 'Acme', 'specifications': {'X': '001.20'}})
        self.assertEqual(row['reviewer_decision'], 'PENDING')
        self.assertEqual(row['proposed_attribute_label'], 'display.size')
        for key in ('corrected_attribute_label', 'expected_value', 'expected_unit', 'qualifiers', 'reviewer_notes'):
            self.assertEqual(row[key], '')

    def test_frozen_configuration_compiles_without_schema_shape_assumptions(self):
        import csv
        taxonomy = h.load_config(h.C / 'taxonomy_v1.yaml')
        dictionary = h.load_config(h.C / 'attribute_dictionary_v1.yaml')
        with (h.C / 'source_attribute_mapping_v1.csv').open(encoding='utf-8-sig', newline='') as stream:
            mappings = list(csv.DictReader(stream))
        inventory = {r['file_id']: r for r in h.load_json(h.PROFILE / 'inventory_details.json')}
        approved, compiled = h.validate_configuration(taxonomy, dictionary, mappings, inventory)
        self.assertEqual(len(approved), 67)
        self.assertEqual(sum(r['predicate']['op'] == 'all' for r in compiled.values()), 19)

    def test_serialized_retention_audit_rejects_loss_of_null_or_precision(self):
        fixture = {'raw_specification_path': '/specifications/x', 'raw_value_state': 'EXPLICIT_NULL', 'raw_value_json': 'null'}
        self.assertTrue(h.retained_fixture_matches(fixture, {'raw_product_json': '{"specifications":{"x":null}}'}))
        self.assertFalse(h.retained_fixture_matches(fixture, {'raw_product_json': '{"specifications":{}}'}))
        fixture.update(raw_value_state='VALUE', raw_value_json='123456789.000001')
        self.assertTrue(h.retained_fixture_matches(fixture, {'raw_product_json': '{"specifications":{"x":123456789.000001}}'}))
        self.assertFalse(h.retained_fixture_matches(fixture, {'raw_product_json': '{"specifications":{"x":123456789.0}}'}))

    def test_proposed_and_confirmed_metadata_do_not_affect_predictions(self):
        rules = [{'target_subcategory': 'laptops', 'product_name_any': ['laptop'], 'independent_spec_key_candidates': ['CPU']}]
        product = {'product_name': 'Laptop Acme', 'specifications': {'CPU': 'Core i7'}}
        prediction = h.classify(product, rules)
        product.update(proposed_taxonomy_label='monitors', approved_taxonomy_label='cpus')
        self.assertEqual(h.classify(product, rules), prediction)


if __name__ == '__main__':
    unittest.main()
