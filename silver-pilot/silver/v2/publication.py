"""One owned local Iceberg table is the atomic boundary for seven datasets.

Consumers pin ONE snapshot before deriving all datasets. HadoopCatalog is not
a durable ViewCatalog and independent table commits are not a transaction.
"""
import json
import os
import re
import time
from contextlib import contextmanager
from pathlib import Path
from urllib.parse import unquote,urlsplit

from . import core

try:
    from pyspark.sql import functions as F
    from .spark_schema import STORE,META,STAGING
except ImportError:  # Host-side tests only need the pure lock/namespace code.
    class F:
        @staticmethod
        def _missing(*a, **k):
            raise RuntimeError('pyspark is required for DataFrame operations')
        col = from_json = _missing
    STORE = META = STAGING = None


class OzoneLockConflict(RuntimeError):
    """Raised by the S3 lock adapter when a conditional lock put is refused."""


try:
    import botocore.exceptions
    _S3_CONFLICT = (botocore.exceptions.ClientError, OzoneLockConflict)
except ImportError:
    _S3_CONFLICT = OzoneLockConflict


def fingerprint(config):
    files={p.name:__import__('hashlib').sha256(p.read_bytes()).hexdigest() for p in sorted(Path(__file__).parent.glob('*.py'))}
    return core.hash_value({'config':config,'code':files,'version':core.VERSION})


def table_name(catalog,namespace):
    if not re.fullmatch(r'[A-Za-z][A-Za-z0-9_]*',catalog) or not re.fullmatch(r'silver_v2_(?:test|prod)(?:_[A-Za-z0-9_]+)?',namespace):
        raise ValueError('publication:isolated_silver_v2_test_or_prod_namespace_required')
    return f'{catalog}.{namespace}.publication_v2'


def staging_table_name(catalog,namespace):
    """Return the durable per-run raw-observation staging table."""
    table_name(catalog,namespace)  # reuse the namespace isolation gate
    return f'{catalog}.{namespace}.staging_v2'


def base_record(kind,key,metadata,policy_hash,product=None,**flags):
    record={'record_type':kind,'record_key':key,'policy_hash':policy_hash,'payload_json':core.json_text(metadata),
            'product':product,'identity_status':flags.get('identity_status','NOT_APPLICABLE'),
            'event_type':flags.get('event_type'),'observation_id':flags.get('observation_id'),
            'listing_id':flags.get('listing_id'),'valid':flags.get('valid',False),'is_current':flags.get('is_current',False)}
    record['payload_hash']=core.hash_value(record)
    return record


def observation_record(row,policy_hash):
    r=row.asDict(recursive=True)
    metadata={field.name:r[field.name] for field in META.fields}
    metadata.update(previous_observation_id=r['previous_observation_id'],duplicate_of=r['duplicate_of'])
    return base_record('OBSERVATION',r['observation_id'],metadata,policy_hash,r['product'],
                       identity_status=r['final_identity_status'],event_type=r['event_type'],
                       observation_id=r['observation_id'],listing_id=r['listing_id'],valid=r['valid'],is_current=r['is_current'])


def hydrate(store):
    return store.where("record_type = 'OBSERVATION'").select(F.from_json('payload_json',META).alias('metadata'),'product').select('metadata.*','product')


def dataset_frames(store):
    observations=store.where("record_type = 'OBSERVATION'")
    history=observations.where('valid')
    attributes=history.select('observation_id','listing_id','identity_status',F.explode('product.specifications.attributes').alias('attribute_id','values'))
    attributes=attributes.select('observation_id','listing_id','identity_status','attribute_id',F.explode('values').alias('value'))
    unmapped=history.select('observation_id','identity_status',F.explode('product.specifications.unmapped').alias('raw_path','raw_value_json'))
    return {'current_products':observations.where("is_current AND valid AND identity_status = 'VERIFIED'").select('product.*'),
            'observation_history':history,'normalized_product_attributes':attributes,
            'unmapped_specifications':unmapped,
            'quarantine':observations.where("NOT valid OR identity_status = 'CONFLICT'"),
            'quality_reports':store.where("record_type = 'QUALITY'"),'processing_ledger':store.where("record_type = 'LEDGER'")}


def pinned_store(spark,table):
    snapshots=spark.sql(f"SELECT snapshot_id FROM {table}.refs WHERE name = 'main'").collect()
    if not snapshots: return spark.table(table),None
    snapshot=snapshots[0]['snapshot_id']
    return spark.read.option('snapshot-id',str(snapshot)).table(table),snapshot


def validate_owned_table(spark,table,policy_hash):
    props={r['key']:r['value'] for r in spark.sql(f'SHOW TBLPROPERTIES {table}').collect()}
    if props.get('silver.owner')!=core.VERSION or props.get('silver.policy_hash')!=policy_hash:
        raise RuntimeError('publication:table_not_owned_or_policy_changed_use_new_namespace')
    actual=spark.table(table).schema
    # Iceberg relaxes nullability; column names and data types must still match.
    if [(f.name,f.dataType.simpleString()) for f in actual]!=[(f.name,f.dataType.simpleString()) for f in STORE]:
        raise RuntimeError('publication:store_schema_mismatch')


@contextmanager
def writer_lock(warehouse,s3_client=None,lock_key=None,lock_bucket=None):
    """Serialize publishers to one owned table.

    A local ``file://`` warehouse uses an O_EXCL lock file. An Ozone/S3 or
    Ozone-O3FS warehouse serializes with a conditionally-created lock object,
    because the Iceberg HadoopCatalog commit on Ozone object storage is not
    itself atomic: only one publisher may be mid-commit at a time. An
    uncertain commit keeps the lock for inspection in both cases - it is
    never auto-released.

    ``lock_bucket`` names the S3 object-store bucket that holds the lock
    object. For an ``o3fs://`` warehouse the Ozone volume is addressed
    through its S3G gateway for the lock, so the bucket is passed
    explicitly (the O3FS URI netloc is the O3FS bucket.volume name, not the
    S3G bucket name).
    """
    uri=urlsplit(warehouse)
    if uri.scheme=='file':
        if uri.netloc not in ('','localhost'): raise ValueError('publication:local_file_warehouse_only')
        folder=Path(unquote(uri.path)).resolve()
        folder.mkdir(parents=True,exist_ok=True)
        lock=folder/'.atomic-silver-v2-publisher.lock'
        fd=os.open(lock,os.O_CREAT|os.O_EXCL|os.O_WRONLY,0o600)
        os.write(fd,json.dumps({'pid':os.getpid(),'owner':core.VERSION}).encode()); os.fsync(fd); os.close(fd)
        try: yield
        except BaseException:
            # An uncertain commit is not a failure acknowledgement. Keep the lock
            # for explicit inspection/reconciliation; never auto-delete a stale lock.
            raise
        else: lock.unlink()
        return
    if uri.scheme in ('s3','s3a','s3v','o3fs'):
        bucket = lock_bucket or uri.netloc
        if uri.scheme == 'o3fs' and not lock_bucket:
            # O3FS URI netloc is the bucket.volume form (e.g. lakehouse-silver.s3v),
            # not the S3G bucket name; the lock object must live on the S3G
            # bucket passed explicitly.
            raise ValueError('publication:o3fs_warehouse_requires_lock_bucket')
        if s3_client is None: raise ValueError('publication:s3_warehouse_requires_s3_client')
        if not lock_key: raise ValueError('publication:s3_lock_key_required')
        deadline=time.time()+int(os.environ.get('SILVER_V2_LOCK_WAIT_SECONDS','30'))
        while True:
            try:
                s3_client.put_object(Bucket=bucket,Key=lock_key,
                    Body=json.dumps({'owner':core.VERSION}).encode(),
                    Metadata={'owner':core.VERSION},IfNoneMatch='*')
                break
            except _S3_CONFLICT:
                # Ozone returns 412, MinIO may vary; any refused conditional
                # put means the lock is held, not that the write is broken.
                if time.time()>=deadline: raise RuntimeError('publication:s3_writer_lock_in_use_keep_for_inspection')
                time.sleep(1); continue
        try: yield
        except BaseException:
            # Same invariant as the local lock: keep the object for reconciliation.
            raise
        else: s3_client.delete_object(Bucket=bucket,Key=lock_key)
        return
    raise ValueError('publication:unsupported_warehouse_scheme:%s'%uri.scheme)


def reconcile(spark,table,plan):
    actual,_=pinned_store(spark,table)
    expected=plan.select('record_type','record_key',F.col('payload_hash').alias('expected_hash'))
    joined=actual.select('record_type','record_key',F.col('payload_hash').alias('actual_hash')).join(expected,['record_type','record_key'],'full')
    if joined.where('actual_hash IS NULL OR expected_hash IS NULL OR actual_hash <> expected_hash').limit(1).count():
        raise RuntimeError('publication:post_commit_reconciliation_failed_keep_lock')
    return actual


def publish(spark,table,warehouse,policy_hash,plan,precommit_check,expected_snapshot=None,
            s3_client=None,s3_lock_key=None,s3_lock_bucket=None):
    # Called only AFTER complete read-only materialization and acceptance gates.
    if plan.where(F.col('record_key').isNull() | F.col('payload_hash').isNull() |
                  ~F.col('record_type').isin('OBSERVATION','LEDGER','QUALITY') |
                  (F.col('policy_hash')!=policy_hash)).limit(1).count():
        raise ValueError('publication:invalid_plan_contract')
    if plan.groupBy('record_type','record_key').count().where('count <> 1').limit(1).count():
        raise ValueError('publication:duplicate_plan_key_before_commit')
    with writer_lock(warehouse,s3_client=s3_client,lock_key=s3_lock_key,lock_bucket=s3_lock_bucket):
        exists=spark.catalog.tableExists(table)
        if exists:
            validate_owned_table(spark,table,policy_hash)
            _,snapshot=pinned_store(spark,table)
            if snapshot!=expected_snapshot:
                raise RuntimeError('publication:base_snapshot_changed_replan_before_commit')
        precommit_check()
        if not exists:
            catalog,namespace,_=table.split('.')
            spark.sql(f'CREATE NAMESPACE IF NOT EXISTS {catalog}.{namespace}')
            (plan.writeTo(table).using('iceberg').tableProperty('format-version','2')
             .tableProperty('silver.owner',core.VERSION).tableProperty('silver.policy_hash',policy_hash)
             .tableProperty('write.distribution-mode','none').create())
        else:
            previous=spark.table(table)
            changes=plan.select('record_type','record_key','payload_hash').exceptAll(previous.select('record_type','record_key','payload_hash'))
            if not changes.limit(1).count():
                reconcile(spark,table,plan)
                return 'IDEMPOTENT_RECONCILED_NO_WRITE'
            plan.createOrReplaceTempView('_atomic_silver_v2_plan')
            spark.sql(f'''MERGE INTO {table} target USING _atomic_silver_v2_plan source
                          ON target.record_type = source.record_type AND target.record_key = source.record_key
                          WHEN MATCHED AND target.payload_hash <> source.payload_hash THEN UPDATE SET *
                          WHEN NOT MATCHED THEN INSERT *''')
        reconcile(spark,table,plan)
    return 'COMMITTED_AND_RECONCILED_SINGLE_TABLE'
