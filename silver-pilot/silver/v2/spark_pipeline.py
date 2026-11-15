"""Local PySpark execution: worker normalization, distributed history, atomic store."""
import json
import os
from collections import Counter
from pathlib import Path
from urllib.parse import urlsplit

from pyspark import StorageLevel
from pyspark.sql import SparkSession,functions as F
from . import audit,core,history,inputs,ozone_inputs,publication
from .spark_schema import OBSERVATION,STORE


def process_partition(descriptors,root,config,ozone_staged_root=None):
    reader=ozone_inputs.file_observations if ozone_staged_root is not None else inputs.file_observations
    for descriptor in descriptors: yield from reader(descriptor,root,config)


def verify_partition(rows):
    counts=Counter()
    for row in rows:
        o=row.asDict(recursive=True); counts['observations']+=1
        if not o['valid']:
            counts['normalization_quarantine']+=1
            if o['raw_json'] is None and o['raw_line_base64'] is None: raise RuntimeError('quarantine:evidence_missing')
            continue
        raw=core.strict_json(o['raw_json']); p=o['product']
        if set(p)!=set(core.FIELDS): raise RuntimeError('canonical:22_field_contract')
        specs=raw['specifications']
        if specs is None:
            if p['specifications'] is not None: raise RuntimeError('preservation:NULL_specifications')
            counts['NULL_specifications_preserved']+=1
        else:
            actual=core.strict_json(p['specifications']['unmapped']['/specifications'])
            if core.hash_value(specs)!=core.hash_value(actual): raise RuntimeError('preservation:raw_specs_lost')
        counts['valid']+=1; counts['raw_specifications_preserved']+=1
        if p['category'] is None: counts['taxonomy_unknown']+=1
        attrs=p['specifications']['attributes'] if p['specifications'] else {}
        if attrs: counts['products_with_attributes']+=1
        for name,values in attrs.items():
            counts['attribute:'+name]+=len(values)
            for value in values:
                raw_value=core.pointer(raw,value['raw_path'])
                if raw_value is core.MISSING or core.json_text(raw_value)!=value['raw_value']:
                    raise RuntimeError('preservation:attribute_raw_value_lost')
                # Never promote a compatibility claim via a dictionary entry.
                if not value['mapping_id'] or not value['input_sha256']: raise RuntimeError('attribute:provenance_missing')
    yield dict(counts)


def collect_counts(frame,columns):
    return [r.asDict(recursive=True) for r in frame.groupBy(*columns).count().collect()]


def run(config,args):
    output=Path(args.output).resolve()
    if output.exists() or output.is_relative_to((args.repo_root/'data').resolve()): raise ValueError('output:existing_or_bronze_path')
    if getattr(args,'ozone',False):
        store=ozone_inputs.OzoneStore(ozone_inputs.env_client(endpoint=args.ozone_endpoint),args.ozone_bucket)
        discovered,skipped=ozone_inputs.discover_units(config,store)
        selected,coverage=ozone_inputs.select_units(config,discovered,args.representative)
        if not selected: raise ValueError('ozone:no_committed_units_selected')
        ozone_staged_root=output/'staged_ozone'
        output.mkdir(parents=True)
        custody=ozone_inputs.stage_files(selected,store,ozone_staged_root,config)
        for d in selected: d['ingest_date']=str(d['ingest_date'])
        coverage['selected_expected_observations']=sum(d['statistics']['product_records'] for d in selected)
        coverage['ozone_units_skipped']=skipped
        root=str(ozone_staged_root)
        precommit=lambda: ozone_inputs.commit_guard(store,selected)
    else:
        selected,coverage=inputs.select_inputs(config,args.representative)
        custody=[inputs.validate_descriptor(d,args.repo_root) for d in selected]
        ozone_staged_root=None; root=str(args.repo_root)
        precommit=lambda: [inputs.validate_descriptor(d,args.repo_root) for d in selected]
    output.mkdir(parents=True,exist_ok=True)
    table=publication.table_name(args.catalog,args.namespace)
    policy_hash=publication.fingerprint(config)
    master=args.spark_master
    if master and master not in ('local[1]','local[2]') and not master.startswith('spark://'):
        raise RuntimeError('preflight:local_or_existing_standalone_cluster_required')
    # A Python-only SparkConf created before the JVM exists cannot see the
    # spark-submit defaults. Leave master unset so SparkSession inherits them.
    builder=SparkSession.builder.appName('Atomic-Silver-V2-Local')
    if master: builder=builder.master(master)
    spark=(builder
           .config('spark.sql.session.timeZone','UTC').config('spark.sql.ansi.enabled','true')
           .config('spark.sql.decimalOperations.allowPrecisionLoss','false')
           .config('spark.sql.shuffle.partitions','4').config('spark.default.parallelism','2')
           .config('spark.sql.extensions','org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions')
           .config(f'spark.sql.catalog.{args.catalog}','org.apache.iceberg.spark.SparkCatalog')
           .config(f'spark.sql.catalog.{args.catalog}.type','hadoop')
           .config(f'spark.sql.catalog.{args.catalog}.warehouse',args.warehouse).getOrCreate())
    spark.sparkContext.setLogLevel('WARN')
    worker=Path(__file__).parent/'v2_worker.zip'
    if worker.exists(): spark.sparkContext.addPyFile(str(worker))
    try:
        actual_master=spark.sparkContext.master
        if actual_master not in ('local[1]','local[2]') and not actual_master.startswith('spark://'):
            raise RuntimeError('preflight:unsupported_actual_master')
        if master and actual_master!=master: raise RuntimeError('preflight:master_does_not_match_request')
        if spark.version!='3.5.7': raise RuntimeError('preflight:unsupported_Spark_version')
        # Default keeps the two-executor-core local contract; a Docker cluster
        # may raise it only by an explicit environment decision.
        max_cores=int(os.environ.get('SILVER_V2_MAX_EXECUTOR_CORES','2'))
        if int(spark.sparkContext.getConf().get('spark.cores.max','2'))>max_cores:
            raise RuntimeError('preflight:executor_core_limit_exceeded')
        if not spark._jvm.java.lang.Class.forName('org.apache.iceberg.Table'): raise RuntimeError('preflight:Iceberg_missing')
        previous=None; base_snapshot=None; ledgers={}
        if spark.catalog.tableExists(table):
            publication.validate_owned_table(spark,table,policy_hash)
            previous,base_snapshot=publication.pinned_store(spark,table)
            for r in previous.where("record_type = 'LEDGER'").select('payload_json').collect():
                payload=json.loads(r['payload_json']); ledgers[payload['file_key']]=payload
        pending=[]
        for d in selected:
            key=core.hash_value([d['source'],d['category'],d['ingest_date'],d['batch_id'],d['path']])
            if key in ledgers:
                if ledgers[key]['input_sha256']!=d['sha256'] or ledgers[key]['policy_hash']!=policy_hash:
                    raise RuntimeError('incremental:immutable_file_or_policy_conflict')
            else: pending.append(d)
        # Same policy and immutable file identity: no normalization on completed files.
        if not pending and previous is not None:
            observations=publication.hydrate(previous).persist(StorageLevel.DISK_ONLY)
            plan=previous
            incremental_status='IDEMPOTENT_RECONCILED_NO_WRITE'
        else:
            rdd=spark.sparkContext.parallelize(pending,min(2,max(1,len(pending)))).mapPartitions(lambda ds:process_partition(ds,root,config,ozone_staged_root))
            incoming=spark.createDataFrame(rdd,OBSERVATION)
            observations=incoming if previous is None else publication.hydrate(previous).unionByName(incoming)
            observations=observations.persist(StorageLevel.DISK_ONLY)
            count=observations.count()
            if count>config['limits']['observations']: raise RuntimeError('resource:persisted_history_row_limit')
            if observations.select('observation_id').distinct().count()!=count: raise RuntimeError('reconciliation:duplicate_observation_id')
            enriched=history.annotate(observations,bool(config['identity_policies'])).persist(StorageLevel.DISK_ONLY)
            observation_plan=spark.createDataFrame(enriched.rdd.map(lambda row:publication.observation_record(row,policy_hash)),STORE)
            summaries=observations.groupBy('file_key','file_id','source','source_category','input_sha256').agg(
                F.count('*').alias('observations'),F.sum(F.col('valid').cast('long')).alias('valid')).collect()
            other=[]
            for summary in summaries:
                data=summary.asDict(); data['policy_hash']=policy_hash
                data['processing_status']='COMMITTED_WITH_DATA_IN_SAME_SNAPSHOT'
                other.append(publication.base_record('LEDGER',data['file_key'],data,policy_hash))
                other.append(publication.base_record('QUALITY',data['file_key'],dict(data,quarantined=data['observations']-data['valid']),policy_hash))
            plan=observation_plan.unionByName(spark.createDataFrame(other,STORE)).persist(StorageLevel.DISK_ONLY)
            plan.count()  # No publication until every worker and every file hash check succeeds.
            incremental_status='READ_ONLY_VALIDATED'
        verification=Counter()
        for counts in observations.rdd.mapPartitions(verify_partition).collect(): verification.update(counts)
        if previous is None and verification['observations']!=coverage['selected_expected_observations']:
            raise RuntimeError('reconciliation:selected_count')
        frames=publication.dataset_frames(plan)
        if frames['current_products'].columns!=core.FIELDS: raise RuntimeError('canonical:current_22_fields')
        if plan.where("is_current AND (NOT valid OR identity_status <> 'VERIFIED')").limit(1).count():
            raise RuntimeError('quality:unverified_current_publication')
        # Actual classifier results are joined to ground truth only after normalization.
        refs=[]
        fixture=Path(args.repo_root)/'eda/reports/silver_semantic_validation_E_20261027/labelled_fixtures.jsonl'
        with fixture.open(encoding='utf8') as f:
            for line in f:
                row=json.loads(line)
                if row['fixture_kind']=='TAXONOMY_PRODUCT': refs.append((row['raw_product_reference']['path'],row['raw_product_reference']['line']))
        ref_frame=spark.createDataFrame(refs,'logical_path string, line_number long')
        actual={}
        for r in observations.join(F.broadcast(ref_frame),['logical_path','line_number']).select('logical_path','line_number','classification_json','raw_line_sha256','input_sha256').collect():
            if r['classification_json']:
                actual[(r['logical_path'],r['line_number'])]={'classification':json.loads(r['classification_json']),
                    'raw_line_sha256':r['raw_line_sha256'],'input_sha256':r['input_sha256']}
        taxonomy=audit.taxonomy_evaluation(args.repo_root,actual,output)
        by_unit=collect_counts(observations,['source','source_category','valid'])
        causes=collect_counts(observations.select(F.explode('issues').alias('issue')),['issue'])
        # Local report is evidence of read-only gates before any Iceberg publication.
        audit.write_json(output/'prepublication_validation.json',{'verification':dict(verification),'taxonomy':taxonomy,
                          'coverage':coverage,'by_unit':by_unit,'issues':causes,'passed':True,'policy_hash':policy_hash})
        if args.export_preview:
            previews={'products_preview':observations.where('valid').select('product.*'),
                      'history_preview':frames['observation_history'],'quarantine_preview':frames['quarantine'],
                      'attributes_preview':frames['normalized_product_attributes']}
            for name,df in previews.items(): df.write.mode('errorifexists').option('ignoreNullFields','false').json(str(output/name))
        if args.write_iceberg:
            # An Ozone S3 warehouse serializes publishers with a conditional
            # lock object instead of a local lock file.
            s3_client=None; s3_lock_key=None
            if urlsplit(args.warehouse).scheme in ('s3','s3a','s3v'):
                s3_client=ozone_inputs.env_client(endpoint=args.ozone_endpoint,bucket=None)
                s3_lock_key='silver-v2/%s.%s.publication.lock' % (args.catalog,args.namespace)
            # Retest file hashes/eligibility immediately before the commit boundary.
            incremental_status=publication.publish(spark,table,args.warehouse,policy_hash,plan,precommit,base_snapshot,
                s3_client=s3_client,s3_lock_key=s3_lock_key)
            published,snapshot=publication.pinned_store(spark,table)
            frames=publication.dataset_frames(published)
            # Round-trip typed Spark/Iceberg values and raw specifications.
            post=Counter()
            for counts in publication.hydrate(published).rdd.mapPartitions(verify_partition).collect(): post.update(counts)
            if post!=verification: raise RuntimeError('preservation:Iceberg_roundtrip_mismatch')
        else: snapshot=None
        logical_counts={name:frame.count() for name,frame in frames.items()}
        events=collect_counts(plan.where("record_type = 'OBSERVATION'"),['identity_status','event_type'])
        report={'version':core.VERSION,'status':incremental_status,'coverage':coverage,'counts':dict(verification),
                'pending_files_processed':len(pending),'skipped_committed_files':len(selected)-len(pending),
                'by_unit':by_unit,'issues':causes,'identity_history_events':events,'taxonomy':taxonomy,
                'logical_dataset_counts':logical_counts,'physical_iceberg_tables':[table] if args.write_iceberg else [],
                'snapshot_id':snapshot,'policy_hash':policy_hash,'input_custody':custody,
                'attribute_dictionary_count':len(config['dictionary']['attributes']),'legacy_attribute_ids':54,
                'attribute_semantic_accuracy':'NOT_MEASURABLE','independent_attribute_value_unit_pairs':0,
                'current_policy':'VERIFIED_IDENTITY_ONLY; EMPTY_POLICIES_MEAN_NO_CURRENT',
                'atomic_boundary':'ONE_ICEBERG_TABLE; derive all seven logical datasets from ONE pinned snapshot',
                'spark_version':spark.version,'iceberg_runtime':'1.10.0',
                'resource_scope':{'master':spark.sparkContext.master,'driver_memory':spark.sparkContext.getConf().get('spark.driver.memory'),
                                  'executor_memory':spark.sparkContext.getConf().get('spark.executor.memory'),
                                  'executor_cores':spark.sparkContext.getConf().get('spark.executor.cores'),
                                  'total_executor_cores':spark.sparkContext.getConf().get('spark.cores.max')}}
        audit.write_json(output/'execution_report.json',report)
        print(json.dumps({'status':incremental_status,'output':str(output),'counts':dict(verification),'datasets':logical_counts,'snapshot':snapshot},ensure_ascii=True))
        return report
    finally: spark.stop()
