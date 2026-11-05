import sys
import unittest
from decimal import Decimal
from pathlib import Path
sys.path.insert(0,str(Path(__file__).resolve().parents[2]))
from v2 import core


class LegacyAttributeReads(unittest.TestCase):
    def test_legacy_ids_read_atomic_values_without_duplicate_storage(self):
        values=[{'number_value':Decimal('15.6'),'unit':'inch'}]
        specs={'attributes':{'display.size_inches':values},'unmapped':{}}
        self.assertIs(core.attribute_values(specs,'display.size',core.load_config()),values)
        self.assertEqual(set(specs['attributes']),{'display.size_inches'})

    def test_resolution_compatibility_never_combines_variants(self):
        config=core.load_config()
        common={'relationship_id':'same-device','raw_path':'/specifications/resolution','raw_value':'"1920x1080"','unit':'pixel','text_value':None}
        width=dict(common,number_value=Decimal('1920'))
        height=dict(common,number_value=Decimal('1080'))
        specs={'attributes':{'display.resolution_width_px':[width],'display.resolution_height_px':[height]}}
        self.assertEqual(core.attribute_values(specs,'display.resolution',config)[0]['text_value'],'1920x1080')
        height['relationship_id']='different-variant'
        self.assertEqual(core.attribute_values(specs,'display.resolution',config),[])


if __name__=='__main__': unittest.main()
