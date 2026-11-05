"""Independent read-only validation of ONE pinned v2 publication snapshot.

Use spark-submit with the same existing cluster resource settings. Only the new
report directory is written. Input files and every Iceberg snapshot are read-only.
"""
import argparse
import json
import sys
from collections import Counter
from pathlib import Path

from pyspark import StorageLevel
from pyspark.sql import SparkSession,functions as F,types as T

sys.path.insert(0,str(Path(__file__).resolve().parents[1]/'silver'))
from v2 import audit,core,inputs,publication
from v2.spark_pipeline import verify_partition
from v2.spark_schema import META


def verify_hashes(rows):
    count=0
    for row in rows:
        record=row.asDict(recursive=True)
        expected=record.pop('payload_hash')
        if core.hash_value(record)!=expected: raise RuntimeError('store:payload_integrity_failed')
        count+=1
    yield count


def run(args):
    output=Path(args.output)
    if output.exists(): raise FileExistsError('postflight:output_exists')
    config=core.load_config(args.config); policy=publication.fingerprint(config)
    table=publication.table_name(args.catalog,args.namespace)
    spark=(SparkSession.builder.appName('Atomic-Silver-V2-ReadOnly-Postflight')
           .config('spark.sql.session.timeZone','UTC').config('spark.sql.shuffle.partitions','4')
           .config('spark.sql.extensions','org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions')
           .config(f'spark.sql.catalog.{args.catalog}','org.apache.iceberg.spark.SparkCatalog')
           .config(f'spark.sql.catalog.{args.catalog}.type','hadoop')
           .config(f'spark.sql.catalog.{args.catalog}.warehouse',args.warehouse).getOrCreate())
    spark.sparkContext.setLogLevel('WARN')
    worker=Path(core.__file__).parent/'v2_worker.zip'
    if worker.exists(): spark.sparkContext.addPyFile(str(worker))
    try:
        publication.validate_owned_table(spark,table,policy)
        store,snapshot=publication.pinned_store(spark,table)
        store=store.persist(StorageLevel.DISK_ONLY)
        physical_rows=store.count()
        if store.select('record_type','record_key').distinct().count()!=physical_rows:
            raise RuntimeError('store:duplicate_record_keys')
        checked=sum(store.rdd.mapPartitions(verify_hashes).collect())
        preservation=Counter()
        for c in publication.hydrate(store).rdd.mapPartitions(verify_partition).collect(): preservation.update(c)
        selected,coverage=inputs.select_inputs(config)
        if preservation['observations']!=coverage['selected_expected_observations']:
            raise RuntimeError('reconciliation:full_snapshot_count')
        custody=[inputs.validate_descriptor(d,args.repo_root) for d in selected]
        frames=publication.dataset_frames(store)
        if frames['current_products'].columns!=core.FIELDS: raise RuntimeError('schema:current_22_field_contract')
        if store.where("is_current AND (NOT valid OR identity_status <> 'VERIFIED')").limit(1).count():
            raise RuntimeError('identity:unverified_current')
        schema=T.StructType(META.fields+[T.StructField('duplicate_of',T.StringType()),T.StructField('previous_observation_id',T.StringType())])
        observations=store.where("record_type = 'OBSERVATION'").withColumn('metadata',F.from_json('payload_json',schema))
        counts=(observations.groupBy(F.col('metadata.source').alias('source'),F.col('metadata.source_category').alias('category'))
                .agg(F.count('*').alias('processed'),F.sum(F.col('valid').cast('long')).alias('valid_history'),
                     F.sum((~F.col('valid')).cast('long')).alias('normalization_invalid'),
                     F.sum((F.col('identity_status')=='CONFLICT').cast('long')).alias('identity_conflicts'),
                     F.sum((F.col('identity_status')=='REVIEW').cast('long')).alias('identity_reviews'),
                     F.sum(F.col('is_current').cast('long')).alias('current_products'),
                     F.sum((F.col('valid') & (F.size('product.specifications.attributes')>0)).cast('long')).alias('products_with_attributes'),
                     F.sum(F.when(F.col('valid'),F.col('metadata.mapped_paths')).otherwise(0)).alias('mapped_source_paths'),
                     F.sum(F.when(F.col('valid'),F.col('metadata.technical_paths')).otherwise(0)).alias('raw_scalar_paths'),
                     F.sum((F.col('valid') & F.col('product.category').isNull()).cast('long')).alias('taxonomy_unknown'),
                     F.sum((F.col('valid') & F.col('product.specifications').isNull()).cast('long')).alias('NULL_specifications_preserved'),
                     F.sum(F.col('metadata.duplicate_of').isNotNull().cast('long')).alias('within_batch_duplicates')))
        verified={(d['source'],d['category']) for d in selected}
        registry=spark.createDataFrame([(u['unit_id'],u['source'],u['category'],(u['source'],u['category']) in verified) for u in config['units']],
                                      'unit_id string, source string, category string, verified_data_available boolean')
        units=[r.asDict() for r in registry.join(counts,['source','category'],'left').fillna(0).orderBy('unit_id').collect()]
        if len(units)!=72 or sum(r['processed'] for r in units)!=preservation['observations']:
            raise RuntimeError('reconciliation:72_unit_inventory')
        actual_files=observations.groupBy(F.col('metadata.file_key').alias('file_key')).agg(F.count('*').alias('actual_observations'))
        ledger=(frames['processing_ledger'].select(F.col('record_key').alias('file_key'),
                F.get_json_object('payload_json','$.observations').cast('long').alias('expected_observations')))
        comparison=ledger.join(actual_files,'file_key','full')
        if comparison.where('actual_observations IS NULL OR expected_observations IS NULL OR actual_observations <> expected_observations').limit(1).count():
            raise RuntimeError('ledger:file_count_mismatch')
        if ledger.count()!=len(selected): raise RuntimeError('ledger:eligible_file_coverage')
        issues=[r.asDict() for r in observations.select(F.explode('metadata.issues').alias('issue')).groupBy('issue').count().collect()]
        logical_counts={name:frame.count() for name,frame in frames.items()}
        attributes_by_source=[r.asDict() for r in frames['normalized_product_attributes']
            .select(F.col('value.source').alias('source'),'attribute_id').groupBy('source','attribute_id').count().orderBy('source','attribute_id').collect()]
        if logical_counts['current_products']!=0 and not config['identity_policies']:
            raise RuntimeError('identity:no_verified_policies_but_current_exists')
        snapshots=[r.asDict() for r in spark.sql(f'SELECT snapshot_id, parent_id, operation FROM {table}.snapshots').collect()]
        output.mkdir(parents=True)
        audit.write_csv(output/'unit_reconciliation.csv',units,list(units[0]))
        audit.write_csv(output/'issue_causes.csv',issues,['issue','count'])
        audit.write_csv(output/'attribute_coverage.csv',attributes_by_source,['source','attribute_id','count'])
        report={'status':'PASS','table':table,'snapshot_id':snapshot,'physical_rows':physical_rows,
                'payload_hashes_checked':checked,'preservation':dict(preservation),'coverage':coverage,
                'logical_dataset_counts':logical_counts,'source_units':units,'issue_counts':issues,
                'attributes_by_source':attributes_by_source,
                'snapshots':snapshots,'policy_hash':policy,'bronze_hashes_unchanged':len(custody),
                'quarantine_semantics':'normalization-invalid observations plus valid identity-conflict observations; identity conflicts remain in history too',
                'within_batch_duplicates':sum(r['within_batch_duplicates'] for r in units),
                'attribute_semantic_accuracy':'NOT_MEASURABLE','confirmed_expected_value_unit_pairs':0}
        audit.write_json(output/'publication_validation.json',report)
        print(json.dumps({k:v for k,v in report.items() if k not in ('source_units','issue_counts')},ensure_ascii=True))
    finally: spark.stop()


if __name__=='__main__':
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--repo-root',type=Path,required=True); p.add_argument('--config',type=Path)
    p.add_argument('--output',type=Path,required=True); p.add_argument('--warehouse',required=True)
    p.add_argument('--catalog',default='silver_v2_local'); p.add_argument('--namespace',default='silver_v2_test_20261028')
    run(p.parse_args())
