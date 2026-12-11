"""Local PySpark execution: worker normalization, distributed history, atomic store."""
import json
import gc
import os
import shutil
from collections import Counter
from pathlib import Path
from urllib.parse import urlsplit

from pyspark import StorageLevel
from pyspark.sql import SparkSession,functions as F
from . import audit,core,history,inputs,ozone_inputs,publication
from .spark_schema import OBSERVATION,STORE,STAGING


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



def ozone_region():
    """Ozone S3G has no real regions; the value only satisfies the S3 client.

    OZONE_S3_REGION (the Gold-V1 convention) wins; AWS_DEFAULT_REGION is the
    Hadoop-S3A compatibility fallback, default us-east-1.
    """
    return os.environ.get('OZONE_S3_REGION') or os.environ.get('AWS_DEFAULT_REGION', 'us-east-1')


def catalog_session_configs(catalog, warehouse, endpoint=None):
    """Build HadoopCatalog and Hadoop S3A configuration from environment."""

    uri = urlsplit(warehouse)

    if uri.scheme in ('s3', 's3a'):
        # Environment variables are the primary configuration source.
        endpoint = (
            os.environ.get('OZONE_S3_ENDPOINT')
            or endpoint
        )

        access_key = os.environ.get('AWS_ACCESS_KEY_ID')
        secret_key = os.environ.get('AWS_SECRET_ACCESS_KEY')
        region = ozone_region()

        path_style = os.environ.get(
            'OZONE_S3_PATH_STYLE_ACCESS', 'true'
        )
        ssl_enabled = os.environ.get(
            'OZONE_S3_SSL_ENABLED', 'false'
        )

        credentials_provider = os.environ.get(
            'OZONE_S3_CREDENTIALS_PROVIDER',
            'org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider'
        )

        required = {
            'OZONE_S3_ENDPOINT': endpoint,
            'AWS_ACCESS_KEY_ID': access_key,
            'AWS_SECRET_ACCESS_KEY': secret_key,
        }

        missing = [
            name for name, value in required.items()
            if not value
        ]

        if missing:
            raise RuntimeError(
                'preflight:ozone_s3_config_missing:'
                + ','.join(missing)
            )

        configs = [
            ('spark.sql.catalog.%s' % catalog,
             'org.apache.iceberg.spark.SparkCatalog'),

            ('spark.sql.catalog.%s.type' % catalog,
             'hadoop'),

            ('spark.sql.catalog.%s.warehouse' % catalog,
             warehouse),

            # Iceberg-level object-store I/O (mirrors the working Gold V1
            # catalog): S3FileIO talks to Ozone S3G directly. Without these the
            # HadoopCatalog falls back to HadoopFileIO and can resolve its
            # default warehouse (/data/warehouse) instead of the S3 bucket.
            # The AWS SDK v2 classes come from iceberg-aws-bundle on
            # /opt/spark/jars/ (runbook prerequisite).
            ('spark.sql.catalog.%s.io-impl' % catalog,
             'org.apache.iceberg.aws.s3.S3FileIO'),

            ('spark.sql.catalog.%s.s3.endpoint' % catalog,
             endpoint),

            ('spark.sql.catalog.%s.s3.path-style-access' % catalog,
             path_style),

            ('spark.sql.catalog.%s.s3.region' % catalog,
             region),

            # The S3FileIO S3Client is built on the EXECUTOR JVM, which does
            # not inherit the driver's docker environment. The catalog
            # s3.region property is applied where the FileIO instance is
            # created, but the AWS SDK v2 region provider chain still needs
            # an explicit AWS_REGION on the executor, and the EC2 metadata
            # probe must be off (Ozone S3G has no IMDS). Without these the
            # first Iceberg write fails with SdkClientException:
            # "Unable to load region from any of the providers".
            ('spark.executorEnv.AWS_REGION',
             region),

            ('spark.executorEnv.AWS_DEFAULT_REGION',
             region),

            ('spark.executorEnv.AWS_EC2_METADATA_DISABLED',
             'true'),

            # JVM-level pin (driver + executor) for the AWS SDK v2 region
            # provider chain. The container env only carries
            # AWS_DEFAULT_REGION (the SDK-v1 name) and AWS_EC2_METADATA_DISABLED,
            # so without an explicit aws.region system property the driver's
            # Iceberg commit fails at S3Client construction.
            ('spark.executor.extraJavaOptions',
             '-Daws.region=%s' % region),

            ('spark.hadoop.fs.s3a.endpoint',
             endpoint),

            ('spark.hadoop.fs.s3a.access.key',
             access_key),

            ('spark.hadoop.fs.s3a.secret.key',
             secret_key),

            ('spark.hadoop.fs.s3a.impl',
             'org.apache.hadoop.fs.s3a.S3AFileSystem'),

            ('spark.hadoop.fs.s3a.path.style.access',
             path_style),

            ('spark.hadoop.fs.s3a.connection.ssl.enabled',
             ssl_enabled),

            ('spark.hadoop.fs.s3a.aws.credentials.provider',
             credentials_provider),
        ]

        return configs

    if uri.scheme == 'o3fs':
        # Ozone native filesystem (O3FS): Iceberg HadoopCatalog talks to the
        # Ozone Manager directly (OzoneFileSystem), bypassing the S3 gateway.
        # The S3G gateway returns 403 (not 404) to the Hadoop S3A/SDK-v1
        # stack on missing keys, which makes HadoopCatalog table resolution
        # fail; the native O3FS protocol has no such quirk.
        #
        # Ozone 2.2.1 does NOT accept the legacy `ofs://om/s3v/...` form the
        # Ozone-1.x client used; its O3FS URL is `o3fs://<volume>.<bucket>/`
        # (an S3V bucket is `<bucket>.s3v`). Recipe proven by
        # silver-pilot/silver/test_ozone_ofs_iceberg.py on the 3.4.3 overlay
        # image. Requires the Ozone O3FS client on the executor classpath
        # (see o3fs.Dockerfile / ozone-client overlay).
        om_address = os.environ.get('OZONE_OM_ADDRESS', 'om')
        replication = os.environ.get('OZONE_REPLICATION', '1')
        return [
            ('spark.sql.catalog.%s' % catalog,
             'org.apache.iceberg.spark.SparkCatalog'),

            ('spark.sql.catalog.%s.type' % catalog,
             'hadoop'),

            ('spark.sql.catalog.%s.warehouse' % catalog,
             warehouse),

            ('spark.hadoop.fs.o3fs.impl',
             'org.apache.hadoop.fs.ozone.OzoneFileSystem'),

            ('spark.hadoop.ozone.om.address',
             om_address),

            ('spark.hadoop.ozone.replication',
             replication),
        ]

    if uri.scheme == 'file':
        return [
            ('spark.sql.catalog.%s' % catalog,
             'org.apache.iceberg.spark.SparkCatalog'),

            ('spark.sql.catalog.%s.type' % catalog,
             'hadoop'),

            ('spark.sql.catalog.%s.warehouse' % catalog,
             warehouse),
        ]

    raise RuntimeError(
        'preflight:unsupported_warehouse_scheme:%s' % uri.scheme
    )

def run(config,args):
    output=Path(args.output).resolve()
    if output.exists() or output.is_relative_to((args.repo_root/'data').resolve()): raise ValueError('output:existing_or_bronze_path')
    if getattr(args,'ozone',False):
        store=ozone_inputs.OzoneStore(ozone_inputs.env_client(endpoint=args.ozone_endpoint),args.ozone_bucket)
        # Support batch-scoped filter via --ingest-date / --batch-id args
        ingest_date = getattr(args, 'ingest_date', None)
        batch_id = getattr(args, 'batch_id', None)
        if ingest_date is not None:
            # validate format YYYY-MM-DD
            import re
            if not re.fullmatch(r'\d{4}-\d{2}-\d{2}', ingest_date):
                raise ValueError('ingest_date:format_must_be_YYYY-MM-DD')
        if batch_id is not None:
            if not batch_id.endswith('Z'):
                raise ValueError('batch_id:must_end_with_Z')
        discovered,skipped=ozone_inputs.discover_units(config,store,
                                                        ingest_date=ingest_date,
                                                        batch_id=batch_id)
        selected,coverage=ozone_inputs.select_units(config,discovered,args.representative)
        if not selected: raise ValueError('ozone:no_committed_units_selected')
        ozone_staged_root=output/'staged_ozone'
        output.mkdir(parents=True)
        for d in selected: d['ingest_date']=str(d['ingest_date'])
        custody=[]
        coverage['selected_expected_observations']=0
        coverage['ozone_units_skipped']=skipped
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
    for key,value in catalog_session_configs(args.catalog,args.warehouse,args.ozone_endpoint):
        builder=builder.config(key,value)
    spark=(builder
           .config('spark.sql.session.timeZone','UTC').config('spark.sql.ansi.enabled','true')
           .config('spark.sql.decimalOperations.allowPrecisionLoss','false')
           .config('spark.sql.shuffle.partitions',os.environ.get('SILVER_V2_SHUFFLE_PARTITIONS','4'))
           .config('spark.default.parallelism',os.environ.get('SILVER_V2_DEFAULT_PARALLELISM','2'))
           # Keep the memory pool bounded on the resource-limited host; the
           # executor-memory/cores come from spark-submit and are the primary
           # OOM levers. These session knobs only shape shuffle granularity.
           .config('spark.sql.extensions','org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions')
           .getOrCreate())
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
        # Pin the AWS SDK v2 region on the DRIVER JVM as well. Iceberg's commit
        # path (manifest/output-file writes) builds its S3Client here; the
        # container env only carries AWS_DEFAULT_REGION (the SDK-v1 name), and
        # SDK v2's SystemSettingsRegionProvider reads AWS_REGION/aws.region.
        if urlsplit(args.warehouse).scheme in ('s3','s3a'):
            java_system_props=spark._jvm.java.lang.System
            java_system_props.setProperty('aws.region',ozone_region())
            java_system_props.setProperty('aws.ec2.imds.disabled','true')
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
        staging_table = publication.staging_table_name(args.catalog,args.namespace)
        staging_run_id = core.hash_value({
            'namespace': args.namespace,
            'policy_hash': policy_hash,
            'files': [core.hash_value([d['source'],d['category'],d['ingest_date'],
                                       d['batch_id'],d['path']]) for d in selected],
        })
        staged_existing=None
        if args.write_iceberg and spark.catalog.tableExists(staging_table):
            staged_existing=spark.table(staging_table).where(
                F.col('staging_run_id') == staging_run_id
            )
            if getattr(args,'ozone',False):
                coverage['selected_expected_observations'] += staged_existing.count()
            staged_keys={r['file_key'] for r in staged_existing.select('file_key').distinct().collect()}
            pending=[d for d in pending if core.hash_value(
                [d['source'],d['category'],d['ingest_date'],d['batch_id'],d['path']]
            ) not in staged_keys]
        # Same policy and immutable file identity: no normalization on completed files.
        if not pending and previous is not None:
            observations=publication.hydrate(previous).persist(StorageLevel.DISK_ONLY)
            plan=previous
            incremental_status='IDEMPOTENT_RECONCILED_NO_WRITE'
        else:
            incoming_batches=[]
            batch_reports=[]
            if staged_existing is not None:
                # Crash-recovery audit trail: rows already durable in the staging
                # table from an earlier, interrupted run of this same run id.
                # They are not re-processed (their files are out of ``pending``)
                # and are folded in by the single consolidation read below.
                batch_reports.append({'batch_id':'staged-existing',
                                      'status':'STAGED',
                                      'output_records':staged_existing.count()})
            batch_size=getattr(args,'batch_size',4)
            for batch in ozone_inputs.iter_batches(pending,batch_size):
                batch_root=root if not getattr(args,'ozone',False) else None
                if getattr(args,'ozone',False):
                    batch_root=ozone_staged_root/batch['batch_id']
                    batch_root.mkdir(parents=True,exist_ok=True)
                    custody.extend(ozone_inputs.stage_files(batch['units'],store,batch_root,config))
                    batch['expected_observations']=sum(
                        d['statistics']['product_records'] for d in batch['units']
                    )
                    coverage['selected_expected_observations'] += batch['expected_observations']
                    batch_root=str(batch_root)
                elif not batch['units']:
                    continue
                rdd=spark.sparkContext.parallelize(
                    batch['units'],min(2,max(1,len(batch['units'])))).mapPartitions(
                        lambda ds, batch_root=batch_root: process_partition(
                            ds,batch_root,config,ozone_staged_root))
                batch_incoming=spark.createDataFrame(rdd,OBSERVATION).persist(StorageLevel.DISK_ONLY)
                # One distributed pass yields input/valid/quarantined together:
                # a row where valid=False is the normalization quarantine count,
                # so input = valid + quarantined (the staged output rows).
                valid_counts={r['valid']:r['count'] for r in batch_incoming.groupBy('valid').count().collect()}
                valid_count=valid_counts.get(True,0); quarantined_count=valid_counts.get(False,0)
                input_count=valid_count+quarantined_count
                if getattr(args,'ozone',False) and input_count != batch['expected_observations']:
                    raise RuntimeError('reconciliation:batch_input_count:%s' % batch['batch_id'])
                if args.write_iceberg:
                    staged=batch_incoming.withColumn('staging_run_id',F.lit(staging_run_id)).withColumn(
                        'staging_batch_id',F.lit(batch['batch_id'])).select(*STAGING.fieldNames())
                    if spark.catalog.tableExists(staging_table):
                        staged.writeTo(staging_table).append()
                    else:
                        (staged.writeTo(staging_table).using('iceberg')
                         .tableProperty('format-version','2')
                         .tableProperty('silver.owner',core.VERSION)
                         .tableProperty('silver.policy_hash',policy_hash)
                         .tableProperty('write.distribution-mode','none').create())
                batch_reports.append({'batch_id':batch['batch_id'],
                                      'status':'STAGED',
                                      'units':batch['unit_count'],
                                      'input_records':input_count,
                                      'valid_records':valid_count,
                                      'quarantined_records':quarantined_count,
                                      'output_records':input_count,
                                      'expected_bytes':batch['expected_bytes']})
                # Resource cleanup BEFORE the next batch. With write_iceberg the
                # result is already durable in the staging table, so the
                # in-memory frame is released; in read-only local mode we keep
                # the frame (bounded to small local runs) to build the union.
                if args.write_iceberg:
                    batch_incoming.unpersist(); del batch_incoming, staged, rdd
                else:
                    incoming_batches.append(batch_incoming)
                shutil.rmtree(batch_root,ignore_errors=True) if getattr(args,'ozone',False) else None
                gc.collect()
            # Consolidation reads the durable staging table ONCE instead of
            # holding N persisted frames in memory - that accumulation was the
            # executor OOM source. Peak memory is now a single scan.
            if args.write_iceberg:
                incoming=spark.table(staging_table).where(
                    F.col('staging_run_id')==F.lit(staging_run_id)).select(*OBSERVATION.fieldNames())
            elif incoming_batches:
                incoming=incoming_batches[0]
                for batch_frame in incoming_batches[1:]:
                    incoming=incoming.unionByName(batch_frame)
            else:
                incoming=spark.createDataFrame([],OBSERVATION)
            observations=incoming if previous is None else publication.hydrate(previous).unionByName(incoming)
            observations=observations.persist(StorageLevel.DISK_ONLY)
            count=observations.count()
            if count>config['limits']['observations']: raise RuntimeError('resource:persisted_history_row_limit')
            if observations.select('observation_id').distinct().count()!=count: raise RuntimeError('reconciliation:duplicate_observation_id')
            enriched=history.annotate(observations,bool(config['identity_policies']))
            observation_plan=spark.createDataFrame(enriched.rdd.map(lambda row:publication.observation_record(row,policy_hash)),STORE)
            del enriched
            # Only the plan is the long-lived structure here; the per-batch
            # observation frames were already released after staging.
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
            # An Ozone S3 or O3FS warehouse serializes publishers with a
            # conditional lock object instead of a local lock file. For o3fs,
            # the lock object lives on the warehouse's S3G bucket because the
            # O3FS URI netloc is the O3FS bucket name (e.g. lakehouse-silver.s3v),
            # not the S3G bucket that holds the lock object.
            s3_client=None; s3_lock_key=None; s3_lock_bucket=None
            scheme=urlsplit(args.warehouse).scheme
            if scheme in ('s3','s3a','s3v','o3fs'):
                s3_client=ozone_inputs.env_client(endpoint=args.ozone_endpoint,bucket=None)
                s3_lock_key='silver-v2/%s.%s.publication.lock' % (args.catalog,args.namespace)
                if scheme=='o3fs': s3_lock_bucket=os.environ.get('SILVER_V2_LOCK_BUCKET','lakehouse-silver')
            # Retest file hashes/eligibility immediately before the commit boundary.
            incremental_status=publication.publish(spark,table,args.warehouse,policy_hash,plan,precommit,base_snapshot,
                s3_client=s3_client,s3_lock_key=s3_lock_key,s3_lock_bucket=s3_lock_bucket)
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
                'batch_size':getattr(args,'batch_size',4),'batches':batch_reports if 'batch_reports' in locals() else [],
                'by_unit':by_unit,'issues':causes,'identity_history_events':events,'taxonomy':taxonomy,
                'logical_dataset_counts':logical_counts,
                'physical_iceberg_tables':([table,staging_table] if args.write_iceberg else []),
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
