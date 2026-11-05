"""Execute with spark-submit in the fixed local Docker image; never production."""
import copy
import os
import sys
import unittest
from pathlib import Path

sys.path.insert(0,str(Path(__file__).resolve().parents[2]))
from pyspark.sql import SparkSession
from v2 import core,inputs,history,publication
from v2.spark_schema import OBSERVATION,STORE


class DistributedContracts(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.output=Path(os.environ.get('SILVER_V2_TEST_OUTPUT','/output'))
        cls.spark=(SparkSession.builder.appName('Atomic-Silver-V2-Contracts')
                   .config('spark.sql.shuffle.partitions','2').config('spark.sql.session.timeZone','UTC')
                   .config('spark.sql.extensions','org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions')
                   .config('spark.sql.catalog.contract','org.apache.iceberg.spark.SparkCatalog')
                   .config('spark.sql.catalog.contract.type','hadoop')
                   .config('spark.sql.catalog.contract.warehouse',(cls.output/'contract_warehouse').as_uri()).getOrCreate())
        worker=Path(__file__).resolve().parents[1]/'v2_worker.zip'
        if worker.exists(): cls.spark.sparkContext.addPyFile(str(worker))
        cls.spark.sparkContext.setLogLevel('ERROR')
        cls.config=core.load_config()
        cls.config['identity_policies']=[{'source':'synthetic','marketplace':'VN','methods':['item_id'],
                                        'evidence':'SYNTHETIC_TEST_CONTRACT_NOT_A_SUPPLIER_APPROVAL','status':'VERIFIED'}]
    @classmethod
    def tearDownClass(cls): cls.spark.stop()

    def test_00_existing_cluster_master_is_inherited(self):
        expected=os.environ.get('SILVER_V2_EXPECTED_MASTER')
        if expected: self.assertEqual(self.spark.sparkContext.master,expected)
        else: self.assertIn(self.spark.sparkContext.master,('local[1]','local[2]','spark://spark-master:7077'))

    def make(self,item,url,price,batch,stamp,line=1,specs=None):
        raw=dict.fromkeys(core.FIELDS)
        raw.update(source='synthetic',marketplace='VN',category='laptops',item_id=item,sku=item,
                   product_url=url,product_name='Laptop Synthetic',price=price,currency='VND',
                   crawler_at=stamp,specifications={'CPU':'Intel Core i5'} if specs is None else specs)
        d={'file_id':1,'source':'synthetic','category':'laptops','schema_version':2,'ingest_date':'2026-10-28',
           'batch_id':batch,'path':'synthetic/'+batch+'.jsonl','sha256':core.hash_value(batch)}
        return inputs.observation(core.json_text(raw).encode(),line,d,self.config)

    def sample(self):
        return [self.make('A','https://test.local/a',100,'b1','2026-10-25T00:00:00Z',1),
                self.make('A','https://test.local/a',100,'b1','2026-10-25T00:00:00Z',2),
                self.make('A','https://test.local/a',100,'b2','2026-10-26T00:00:00Z'),
                self.make('A','https://test.local/a',90,'b3','2026-10-27T00:00:00Z'),
                self.make('B','https://test.local/b',0,'b1','2026-10-25T00:00:00Z',8),
                self.make('C1','https://test.local/shared',10,'b1','2026-10-25T00:00:00Z',3),
                self.make('C2','https://test.local/shared',20,'b1','2026-10-25T00:00:00Z',4),
                self.make('D','https://test.local/d',40,'b1','2026-10-25T00:00:00Z',5),
                self.make('D','https://test.local/d',50,'b1','2026-10-25T00:00:00Z',6),
                self.make('E','https://test.local/e',60,'b1','2026-10-25T00:00:00Z',7),
                self.make('E','https://test.local/e',70,'b2','2026-10-25T00:00:00Z',7)]

    def test_01_conflicting_listing_does_not_block_independent_current(self):
        rows=history.annotate(self.spark.createDataFrame(self.sample(),OBSERVATION),True).collect()
        current=[r for r in rows if r['is_current']]
        self.assertEqual({r['product']['item_id'] for r in current},{'A','B'})
        self.assertEqual(next(r['product']['price'] for r in current if r['product']['item_id']=='B'),0)
        self.assertEqual(sum(r['final_identity_status']=='CONFLICT' for r in rows),4)
        self.assertEqual(sum(r['event_type']=='ORDER_REVIEW' for r in rows),2)
        self.assertEqual(sum(r['event_type']=='UNCHANGED' for r in rows),1)
        self.assertEqual(sum(r['event_type']=='PRICE_CHANGED' for r in rows),1)
        self.assertEqual(sum(r['duplicate_of'] is not None for r in rows),1)
        self.assertEqual(len(rows),11)

    def test_02_single_commit_and_incremental_rerun(self):
        policy=publication.fingerprint(self.config)
        table=publication.table_name('contract','silver_v2_test_contract')
        first=self.spark.createDataFrame(self.sample()[:5],OBSERVATION)
        enriched=history.annotate(first,True)
        plan=self.spark.createDataFrame(enriched.rdd.map(lambda r:publication.observation_record(r,policy)),STORE).cache()
        warehouse=(self.output/'contract_warehouse').as_uri()
        status=publication.publish(self.spark,table,warehouse,policy,plan,lambda:None)
        self.assertEqual(status,'COMMITTED_AND_RECONCILED_SINGLE_TABLE')
        stored,snapshot=publication.pinned_store(self.spark,table)
        self.assertEqual(stored.count(),5)
        self.assertEqual(publication.dataset_frames(stored)['current_products'].columns,core.FIELDS)
        self.assertEqual(publication.dataset_frames(stored)['current_products'].count(),2)
        status=publication.publish(self.spark,table,warehouse,policy,plan,lambda:None,snapshot)
        self.assertEqual(status,'IDEMPOTENT_RECONCILED_NO_WRITE')
        self.assertEqual(publication.pinned_store(self.spark,table)[1],snapshot)
        combined=publication.hydrate(stored).unionByName(self.spark.createDataFrame(self.sample()[5:],OBSERVATION))
        later=history.annotate(combined,True)
        new_plan=self.spark.createDataFrame(later.rdd.map(lambda r:publication.observation_record(r,policy)),STORE).cache()
        publication.publish(self.spark,table,warehouse,policy,new_plan,lambda:None,snapshot)
        updated,new_snapshot=publication.pinned_store(self.spark,table)
        self.assertNotEqual(new_snapshot,snapshot)
        self.assertEqual(updated.count(),11)
        self.assertEqual(publication.dataset_frames(updated)['current_products'].count(),2)
        self.assertEqual(publication.dataset_frames(updated)['quarantine'].count(),4)
        self.assertEqual(self.spark.read.option('snapshot-id',str(snapshot)).table(table).count(),5)

    def test_03_failed_precommit_keeps_no_success_and_no_table(self):
        policy=publication.fingerprint(self.config)
        table=publication.table_name('contract','silver_v2_test_failed')
        plan=self.spark.createDataFrame([],STORE)
        def abort(): raise RuntimeError('INJECTED_BEFORE_COMMIT')
        with self.assertRaisesRegex(RuntimeError,'INJECTED_BEFORE_COMMIT'):
            publication.publish(self.spark,table,(self.output/'contract_failure_warehouse').as_uri(),policy,plan,abort)
        self.assertFalse(self.spark.catalog.tableExists(table))
        self.assertTrue((self.output/'contract_failure_warehouse/.atomic-silver-v2-publisher.lock').exists())

    def test_04_plan_key_collision_is_rejected_before_lock_or_commit(self):
        policy=publication.fingerprint(self.config)
        record=publication.base_record('QUALITY','duplicate',{},policy)
        plan=self.spark.createDataFrame([record,record],STORE)
        warehouse=self.output/'duplicate_rejected_warehouse'
        with self.assertRaisesRegex(ValueError,'duplicate_plan_key_before_commit'):
            publication.publish(self.spark,'contract.silver_v2_test_duplicate.publication_v2',warehouse.as_uri(),policy,plan,lambda:None)
        self.assertFalse(warehouse.exists())


if __name__=='__main__': unittest.main()
