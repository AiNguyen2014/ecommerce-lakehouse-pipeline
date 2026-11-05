import copy
import sys
import unittest
from decimal import Decimal
from pathlib import Path

sys.path.insert(0,str(Path(__file__).resolve().parents[2]))
from v2 import core


class ScopedAtomicBindings(unittest.TestCase):
    def test_generic_atomic_units_require_explicit_role(self):
        c={'role_verified':True,'attribute_id':'battery.capacity_wh','data_type':'decimal','unit':'Wh'}
        self.assertEqual(core.parse_atomic('typed_scalar','56.5 Wh',c),{'battery.capacity_wh':(Decimal('56.5'),'Wh')})
        for text in ('5600 mAh','up to 56.5 Wh','56.5 Wh / 80 Wh'):
            with self.assertRaises(ValueError): core.parse_atomic('typed_scalar',text,c)
        with self.assertRaises(ValueError): core.parse_atomic('typed_scalar','56.5 Wh',dict(c,role_verified=False))

    def test_clock_role_and_gpu_kind_are_literal(self):
        self.assertEqual(core.parse_atomic('cpu_frequency','3.2 GHz',{'role':'base'})['cpu.base_frequency_ghz'],(Decimal('3.2'),'GHz'))
        with self.assertRaises(ValueError): core.parse_atomic('cpu_frequency','up to 5.0 GHz',{'role':'base'})
        self.assertEqual(core.parse_atomic('gpu_classification','Integrated',{})['gpu.classification'],('integrated',None))
        with self.assertRaises(ValueError): core.parse_atomic('gpu_classification','NVIDIA RTX',{})

    def test_exact_kit_arithmetic_and_composite_role_guards(self):
        values=core.parse_atomic('installed_memory','2 x 8.12345678901234567890123456789GB',{'installed_kit_verified':True})
        self.assertEqual(values['memory.installed_capacity_gb'][0],Decimal('16.24691357802469135780246913578'))
        with self.assertRaises(ValueError): core.parse_atomic('cpu_claim','Intel Core i5 (6 cores)',{})
        with self.assertRaises(ValueError): core.parse_atomic('color_gamut','100% sRGB',{})
        self.assertEqual(core.parse_atomic('color_gamut','100% sRGB',{'coverage_semantics_verified':True})['display.color_gamut_coverage_percent'],(Decimal('100'),'percent'))

    def test_pending_source_binding_never_emits(self):
        config=copy.deepcopy(core.load_config())
        d=next(x for x in config['snapshot'] if x['source']=='hoanghamobile' and x['category']=='laptop' and x['eligibility']=='verified_local')
        raw={'specifications':{'RAM kit installed':'2 x 8GB DDR5'}}
        binding={'binding_id':'SYNTHETIC_TEST_ONLY','source':d['source'],'source_category':d['category'],
                 'schema_version':d['schema_version'],'file_ids':[d['file_id']],'product_subtypes':['laptops'],
                 'raw_path':'/specifications/RAM kit installed','parser':'installed_memory',
                 'context':{'installed_kit_verified':True},'status':'PENDING','enabled':True,
                 'reviewer':'test-fixture-author','review_evidence':'synthetic contract only, never live configuration'}
        config['atomic_bindings_v2']=[binding]
        result=core.normalize_specs(raw,d,{'subcategory':'laptops'},config,'test-observation')[0]
        self.assertFalse(result['attributes'])
        binding['status']='APPROVED'
        result=core.normalize_specs(raw,d,{'subcategory':'laptops'},config,'test-observation')[0]
        self.assertEqual(result['attributes']['memory.installed_capacity_gb'][0]['number_value'],16)
        self.assertEqual(result['unmapped']['/specifications'],core.json_text(raw['specifications']))
        self.assertEqual(len({v[0]['relationship_id'] for v in result['attributes'].values()}),1)
        binding['schema_version']=99
        self.assertFalse(core.normalize_specs(raw,d,{'subcategory':'laptops'},config,'test-observation')[0]['attributes'])

    def test_original_unit_is_a_source_token_not_the_canonical_unit(self):
        self.assertEqual(core.original_unit('24 inches','inch'),'inches')
        self.assertEqual(core.original_unit('1920 x 1080 px','pixel'),'px')
        self.assertIsNone(core.original_unit('1920 x 1080','pixel'))
        self.assertIsNone(core.original_unit('8','count'))
        self.assertEqual(core.original_unit('8 cores','count'),'cores')


if __name__=='__main__': unittest.main()
