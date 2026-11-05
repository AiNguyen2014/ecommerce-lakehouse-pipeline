"""Read-only diagnosis of synthetic contract plan versus its committed snapshot."""
import os
from pathlib import Path
from pyspark.sql import SparkSession
from v2 import core,history,publication
from v2.spark_schema import OBSERVATION,STORE
from v2.tests.spark_contracts import DistributedContracts

root=Path(os.environ['SILVER_V2_TEST_OUTPUT'])
spark=(SparkSession.builder.appName('V2-ReadOnly-Reconciliation-Diagnosis')
       .config('spark.sql.session.timeZone','UTC').config('spark.sql.shuffle.partitions','2')
       .config('spark.sql.extensions','org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions')
       .config('spark.sql.catalog.contract','org.apache.iceberg.spark.SparkCatalog')
       .config('spark.sql.catalog.contract.type','hadoop')
       .config('spark.sql.catalog.contract.warehouse',(root/'contract_warehouse').as_uri()).getOrCreate())
spark.sparkContext.setLogLevel('ERROR')
spark.sparkContext.addPyFile(str(Path(core.__file__).parent/'v2_worker.zip'))
try:
    case=DistributedContracts()
    case.config=core.load_config()
    case.config['identity_policies']=[{'source':'synthetic','marketplace':'VN','methods':['item_id'],
        'evidence':'SYNTHETIC_TEST_CONTRACT_NOT_A_SUPPLIER_APPROVAL','status':'VERIFIED'}]
    actual,snapshot=publication.pinned_store(spark,'contract.silver_v2_test_contract.publication_v2')
    existing={r['record_key']:r.asDict(recursive=True) for r in actual.collect()}
    policy=next(iter(existing.values()))['policy_hash']
    source=spark.createDataFrame(case.sample()[:5],OBSERVATION)
    annotated=history.annotate(source,True)
    plan=spark.createDataFrame(annotated.rdd.map(lambda r:publication.observation_record(r,policy)),STORE).cache()
    expected={r['record_key']:r.asDict(recursive=True) for r in plan.collect()}
    report={'snapshot':snapshot,'actual_rows':actual.count(),'actual_unique_keys':len(existing),
            'expected_rows':plan.count(),'expected_unique_keys':len(expected),'differences':[]}
    for key in sorted(set(existing)|set(expected)):
        a=existing.get(key); e=expected.get(key)
        if a!=e:
            report['differences'].append({'key':key,'fields':[k for k in set(a or {})|set(e or {}) if (a or {}).get(k)!=(e or {}).get(k)],
                'actual':a,'expected':e})
    print(core.json_text(report))
    (root/'reconciliation_diagnosis.json').write_text(core.json_text(report),encoding='utf8')
finally: spark.stop()
