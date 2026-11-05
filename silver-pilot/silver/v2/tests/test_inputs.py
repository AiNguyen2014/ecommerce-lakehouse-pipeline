import copy
import sys
import unittest
from pathlib import Path

sys.path.insert(0,str(Path(__file__).resolve().parents[2]))
from v2 import core, inputs


class VerifiedInputContracts(unittest.TestCase):
    def test_inventory_reports_real_coverage(self):
        config=core.load_config()
        selected,coverage=inputs.select_inputs(config)
        self.assertEqual(len(selected),178)
        self.assertEqual(coverage['verified_units'],61)
        self.assertEqual(coverage['diagnostic_only_units'],11)
        self.assertEqual(coverage['configured_units'],72)
        self.assertEqual(sum(d['statistics']['product_records'] for d in selected),93404)

    def test_ineligible_descriptor_never_processed(self):
        d=next(d for d in core.load_config()['snapshot'] if d['eligibility']!='verified_local')
        with self.assertRaises(ValueError): inputs.validate_descriptor(d,Path('.'))

    def test_verified_files_must_match_hash_and_manifest(self):
        root=Path(__file__).resolve().parents[4]
        d=next(d for d in core.load_config()['snapshot'] if d['eligibility']=='verified_local')
        inputs.validate_descriptor(d,root)
        altered=copy.deepcopy(d); altered['sha256']='0'*64
        with self.assertRaises(ValueError): inputs.validate_descriptor(altered,root)


if __name__=='__main__': unittest.main()
