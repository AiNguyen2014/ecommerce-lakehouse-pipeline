"""Spark/Iceberg Gold orchestration.

This module is the only layer that touches the Silver Iceberg table. It pins
Silver ``refs/main`` before reading, turns the typed rows into deterministic
Gold records, and publishes one owned Gold publication table. All Gold logical
datasets remain atomically consumable from that one snapshot.
"""
from __future__ import annotations

import hashlib
import json
import os
import shutil
import re
import traceback
from contextlib import contextmanager
from pathlib import Path
from urllib.parse import unquote, urlsplit

from . import gold_transform, gold_keys

GOLD_VERSION = 'gold-v1'


def validate_namespace(catalog, namespace):
    if not re.fullmatch(r'[A-Za-z][A-Za-z0-9_]*', catalog):
        raise ValueError('gold:invalid_catalog')
    if not re.fullmatch(r'gold_v1_(?:test|prod)(?:_[A-Za-z0-9_]+)?', namespace):
        raise ValueError('gold:isolated_gold_v1_namespace_required')
    return f'{catalog}.{namespace}.publication_v1'


def silver_table(catalog, namespace, table='publication_v2'):
    if not re.fullmatch(r'[A-Za-z][A-Za-z0-9_]*', catalog):
        raise ValueError('gold:invalid_silver_catalog')
    if not re.fullmatch(r'silver_v2_prod(?:_[A-Za-z0-9_]+)?', namespace):
        raise ValueError('gold:production_silver_namespace_required')
    if table != 'publication_v2':
        raise ValueError('gold:publication_v2_required')
    return f'{catalog}.{namespace}.{table}'


def policy_hash(config_path, source_policy_hash, source_snapshot_id):
    """Hash Gold code/config and pinned Silver lineage into one policy id."""
    config_bytes = Path(config_path).read_bytes()
    code_files = sorted(Path(__file__).parent.glob('*.py'))
    code = {p.name: hashlib.sha256(p.read_bytes()).hexdigest() for p in code_files}
    payload = {'version': GOLD_VERSION,
               'config_sha256': hashlib.sha256(config_bytes).hexdigest(),
               'gold_code_sha256': code,
               'source_policy_hash': source_policy_hash,
               'source_snapshot_id': int(source_snapshot_id)}
    return hashlib.sha256(json.dumps(payload, sort_keys=True,
                                     separators=(',', ':')).encode()).hexdigest()


def _snapshot_id(spark, table):
    rows = spark.sql(f"SELECT snapshot_id FROM {table}.refs WHERE name = 'main'").collect()
    if not rows or rows[0]['snapshot_id'] is None:
        raise RuntimeError('gold:Silver_refs_main_missing')
    return int(rows[0]['snapshot_id'])


def _catalog_session_configs(catalog, warehouse):
    """Catalog Spark configs for O3FS, S3 (Ozone S3G), or local files.

    Mirrors silver-pilot's spark_pipeline.catalog_session_configs. S3 object
    stores have no atomic rename, so we use SparkCatalog (type=hadoop) with
    S3FileIO plus the S3 writer lock below to keep the single-publisher
    invariant that makes the rename-based commit safe on a S3 gateway.
    """
    import os
    from urllib.parse import urlsplit
    uri = urlsplit(warehouse)
    if uri.scheme in ('s3', 's3a'):
        endpoint = os.environ.get('OZONE_S3_ENDPOINT', 'http://ozone-s3g:9878')
        region = os.environ.get('OZONE_S3_REGION', 'us-east-1')
        if not (os.environ.get('AWS_ACCESS_KEY_ID') and os.environ.get('AWS_SECRET_ACCESS_KEY')):
            raise RuntimeError('gold:preflight_s3_credentials_missing')
        return [
            (f'spark.sql.catalog.{catalog}', 'org.apache.iceberg.spark.SparkCatalog'),
            (f'spark.sql.catalog.{catalog}.type', 'hadoop'),
            (f'spark.sql.catalog.{catalog}.warehouse', warehouse),
            (f'spark.sql.catalog.{catalog}.io-impl', 'org.apache.iceberg.aws.s3.S3FileIO'),
            (f'spark.sql.catalog.{catalog}.s3.endpoint', endpoint),
            (f'spark.sql.catalog.{catalog}.s3.path-style-access', 'true'),
            (f'spark.sql.catalog.{catalog}.s3.region', region),
        ]
    if uri.scheme == 'o3fs':
        return [
            (f'spark.sql.catalog.{catalog}', 'org.apache.iceberg.spark.SparkCatalog'),
            (f'spark.sql.catalog.{catalog}.type', 'hadoop'),
            (f'spark.sql.catalog.{catalog}.warehouse', warehouse),
            ('spark.hadoop.fs.o3fs.impl', 'org.apache.hadoop.fs.ozone.OzoneFileSystem'),
            ('spark.hadoop.ozone.om.address', os.environ.get('OZONE_OM_ADDRESS', 'om')),
            ('spark.hadoop.ozone.replication', os.environ.get('OZONE_REPLICATION', '1')),
        ]
    if uri.scheme == 'file':
        return [
            (f'spark.sql.catalog.{catalog}', 'org.apache.iceberg.spark.SparkCatalog'),
            (f'spark.sql.catalog.{catalog}.type', 'hadoop'),
            (f'spark.sql.catalog.{catalog}.warehouse', warehouse),
        ]
    raise ValueError(f'gold:unsupported_warehouse_scheme:{uri.scheme}')


def _spark_session(args):
    from pyspark.sql import SparkSession
    builder = SparkSession.builder.appName('Atomic-Gold-V1')
    if args.spark_master:
        builder = builder.master(args.spark_master)
    for catalog, warehouse in ((args.silver_catalog, args.silver_warehouse),
                               (args.gold_catalog, args.warehouse)):
        for key, value in _catalog_session_configs(catalog, warehouse):
            builder = builder.config(key, value)
    return (builder.config('spark.sql.session.timeZone', 'UTC')
            .config('spark.sql.ansi.enabled', 'true')
            .config('spark.sql.extensions',
                    'org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions')
            .config('spark.sql.shuffle.partitions', os.environ.get('GOLD_SHUFFLE_PARTITIONS', '8'))
            .config('spark.default.parallelism', os.environ.get('GOLD_SHUFFLE_PARTITIONS', '8'))
            .getOrCreate())


def _listing_group_fn(source_snapshot, source_policy, bc_config):
    """Per-listing transform for an RDD groupByKey running on executors."""
    def per_listing(item):
        key, rows_iter = item
        records = []
        for row in rows_iter:
            d = row.asDict(recursive=True)
            records.append({'record_type': 'OBSERVATION',
                            'observation_id': d['observation_id'],
                            'listing_id': key,
                            'batch_id': d.get('batch_id'),
                            'ingest_date': d.get('ingest_date'),
                            'valid': True,
                            'is_current': d.get('is_current', False),
                            'product': d.get('product')})
        return gold_transform.listing_results(key, records,
                                              config=bc_config.value,
                                              source_snapshot_id=source_snapshot,
                                              source_policy_hash=source_policy)
    return per_listing


def _executor_listing_results(observations, source_snapshot, source_policy, config):
    """Group compact observation rows; carry raw specs only on each latest row."""
    from pyspark.sql import functions as F
    from pyspark.sql.window import Window

    source = observations.where('listing_id IS NOT NULL')
    product = F.col('product')
    history_product = product.dropFields('specifications')
    compact = source.select(
        'listing_id', 'observation_id', 'is_current',
        history_product.alias('product_history'),
        F.get_json_object('payload_json', '$.batch_id').alias('batch_id'),
        F.get_json_object('payload_json', '$.ingest_date').alias('ingest_date'),
        F.coalesce(product['crawler_at'].cast('string'), F.lit('')).alias('_gold_order_time'))
    order = Window.partitionBy('listing_id').orderBy(
        F.col('_gold_order_time').desc(), F.col('observation_id').desc())
    ranked = compact.withColumn('_gold_latest_rank', F.row_number().over(order))
    latest_keys = ranked.where('_gold_latest_rank = 1').select('listing_id', 'observation_id')

    # Raw and unmapped specifications are large. Join them back for only the
    # latest observation per listing; history facts need only compact fields.
    latest_specs = source.select(
        'listing_id', 'observation_id',
        F.col('product.specifications').alias('_gold_specifications'))
    latest_specs = latest_specs.join(latest_keys, ['listing_id', 'observation_id'], 'inner')
    picked = ranked.join(latest_specs, ['listing_id', 'observation_id'], 'left')
    product_fields = [
        'source', 'marketplace', 'category', 'item_id', 'brand', 'sku',
        'product_name', 'original_price', 'discount_percent', 'price', 'currency',
        'condition', 'stock_quantity', 'description', 'rating', 'review_count',
        'is_pre_order', 'buying_options', 'image_url', 'product_url', 'crawler_at',
    ]
    compact_product = F.struct(
        *[F.col('product_history').getField(name).alias(name) for name in product_fields],
        F.col('_gold_specifications').alias('specifications'))
    picked = picked.select('listing_id', 'observation_id', 'is_current',
                           'batch_id', 'ingest_date', compact_product.alias('product'))
    bc_config = observations.sparkSession.sparkContext.broadcast(config)
    partitions = int(os.environ.get('GOLD_SHUFFLE_PARTITIONS', '8'))
    grouped = picked.rdd.map(lambda row: (row['listing_id'], row)).groupByKey(partitions)
    return grouped.map(_listing_group_fn(source_snapshot, source_policy, bc_config))


def _merge_executor_results(outcomes, config, source_snapshot, source_policy):
    return gold_transform.merge_listing_results(
        outcomes, config, source_snapshot_id=source_snapshot,
        source_policy_hash=source_policy)


def _serialize_rows_distributed(outcomes, config, source_snapshot_id, source_policy_hash, gold_policy_hash, spark):
    """Build publication rows without collecting all listing outcomes."""
    from pyspark.sql import types as T
    rows = outcomes.mapPartitions(lambda it: _serialize_outcome_partition(
        it, config, source_snapshot_id, source_policy_hash, gold_policy_hash))
    schema = T.StructType([T.StructField('dataset_name', T.StringType(), False),
                           T.StructField('row_key', T.StringType(), False),
                           T.StructField('policy_hash', T.StringType(), False),
                           T.StructField('source_snapshot_id', T.LongType(), False),
                           T.StructField('payload_hash', T.StringType(), False),
                           T.StructField('payload_json', T.StringType(), False)])
    return spark.createDataFrame(rows, schema=schema)


def _serialize_outcome_partition(outcomes, config, source_snapshot_id, source_policy_hash, gold_policy_hash):
    for outcome in outcomes:
        frames = gold_transform.merge_listing_results([outcome], config,
            source_snapshot_id=source_snapshot_id, source_policy_hash=source_policy_hash)
        for row in _serialize_rows(frames, source_snapshot_id, source_policy_hash, gold_policy_hash):
            yield row


def _serialize_rows(frames, source_snapshot_id, source_policy_hash, gold_policy_hash):
    rows = []
    key_fields = {
        'dim_date': 'date_key',
        'dim_category': 'category_key',
        'dim_retailer': 'retailer_key',
        'dim_product_group': 'product_group_key',
        'dim_product': 'product_key',
        'product_listing': 'listing_key',
        'fact_product_listing': 'listing_observation_key',
        'fact_product_specification': 'product_spec_key',
        'fact_product_rating': 'rating_key',
    }
    for dataset, values in sorted(frames.items()):
        key_field = key_fields.get(dataset)
        if key_field is None:
            raise ValueError(f'gold:unknown_dataset:{dataset}')
        for value in values:
            natural = value.get(key_field)
            if natural is None:
                raise ValueError(f'gold:missing_row_key:{dataset}:{key_field}')
            payload = dict(value)
            payload['source_snapshot_id'] = source_snapshot_id
            payload['source_policy_hash'] = source_policy_hash
            payload['gold_policy_hash'] = gold_policy_hash
            payload_json = json.dumps(payload, ensure_ascii=False, sort_keys=True,
                                      default=str, separators=(',', ':'))
            rows.append({'dataset_name': dataset, 'row_key': str(natural),
                         'policy_hash': gold_policy_hash,
                         'source_snapshot_id': int(source_snapshot_id),
                         'payload_hash': hashlib.sha256(payload_json.encode()).hexdigest(),
                         'payload_json': payload_json})
    return rows


def _write_full_export(publication_rows, output_path, source_gold_table,
                       gold_snapshot_id, source_snapshot_id, source_policy_hash,
                       gold_policy_hash):
    """Stream the published payloads into the canonical AI/Neon export.

    ``publication_rows`` contains one canonical JSON payload per Gold row.
    Iterating one dataset at a time avoids collecting the full publication in
    the Spark driver while producing the row-oriented export expected by the
    Neon sync job.
    """
    datasets = ['dim_product', 'product_listing', 'fact_product_listing',
                'fact_product_specification', 'fact_product_rating',
                'dim_product_group', 'dim_category', 'dim_retailer', 'dim_date']
    output_path = Path(output_path)
    temporary_path = output_path.with_suffix(output_path.suffix + '.tmp')
    export_meta = {
        'export_type': 'gold_ai_recommendation_full',
        'source_gold_table': source_gold_table,
        'gold_snapshot_id': int(gold_snapshot_id),
        'source_snapshot_id': int(source_snapshot_id),
        'source_policy_hash': source_policy_hash,
        'gold_policy_hash': gold_policy_hash,
        'generated_from': 'Gold Spark publication job',
        'observed_at_timezone': 'UTC',
        'registry_version': None,
        'registry_status': 'PENDING_DE_APPROVAL',
        'metadata_semantics': {
            'gold_snapshot_id': 'Iceberg snapshot ID of the Gold publication table.',
            'source_snapshot_id': 'Iceberg snapshot ID of the Silver source publication.',
        },
    }
    parts_root = output_path.parent / ('.' + output_path.stem + '_parts')
    if parts_root.exists():
        shutil.rmtree(parts_root)
    with temporary_path.open('w', encoding='utf-8') as handle:
        handle.write('{')
        first = True
        for key, value in export_meta.items():
            if not first:
                handle.write(',')
            json.dump(key, handle, ensure_ascii=False)
            handle.write(':')
            json.dump(value, handle, ensure_ascii=False, separators=(',', ':'))
            first = False
        handle.write(',"datasets":{')
        for dataset_index, dataset in enumerate(datasets):
            if dataset_index:
                handle.write(',')
            json.dump(dataset, handle, ensure_ascii=False)
            handle.write(':[')
            row_first = True
            rows = publication_rows.where(publication_rows.dataset_name == dataset)
            dataset_parts = parts_root / dataset
            rows.select('payload_json').write.mode('overwrite').text(str(dataset_parts))
            for part_path in sorted(dataset_parts.glob('part-*')):
                with part_path.open('r', encoding='utf-8') as part:
                    for payload_json in part:
                        if not row_first:
                            handle.write(',')
                        handle.write(payload_json.rstrip('\n'))
                        row_first = False
            handle.write(']')
        handle.write('}}\n')
    shutil.rmtree(parts_root)
    temporary_path.replace(output_path)


def _s3_lock_key(table):
    """S3 publication lock key for an owned Gold table."""
    catalog, namespace, _ = table.split('.')
    return 'gold-v1/%s.%s.publication.lock' % (catalog, namespace)


def _s3_lock_client(warehouse):
    """Build the conditional-lock S3 client for S3 or native O3FS warehouses."""
    uri = urlsplit(warehouse)
    if uri.scheme not in ('s3', 's3a', 'o3fs'):
        return None
    import boto3
    from botocore.config import Config
    endpoint = os.environ.get('OZONE_S3_ENDPOINT') or 'http://ozone-s3g:9878'
    if not (os.environ.get('AWS_ACCESS_KEY_ID') and os.environ.get('AWS_SECRET_ACCESS_KEY')):
        raise RuntimeError('gold:o3fs_lock_requires_s3g_credentials')
    client_kwargs = {
        'region_name': os.environ.get('OZONE_S3_REGION', 'us-east-1'),
        'aws_access_key_id': os.environ.get('AWS_ACCESS_KEY_ID'),
        'aws_secret_access_key': os.environ.get('AWS_SECRET_ACCESS_KEY'),
        'config': Config(s3={'addressing_style': 'path'}, signature_version='s3v4'),
    }
    if endpoint:
        client_kwargs['endpoint_url'] = endpoint
    return boto3.client('s3', **client_kwargs)


def _s3_lock_bucket(warehouse):
    """Return the S3G bucket for a lock; O3FS authority is bucket.volume."""
    if urlsplit(warehouse).scheme != 'o3fs':
        return None
    bucket = os.environ.get('GOLD_O3FS_LOCK_BUCKET')
    if not bucket:
        raise RuntimeError('gold:o3fs_lock_bucket_required')
    return bucket


@contextmanager
def writer_lock(warehouse, s3_client=None, lock_key=None, lock_bucket=None):
    """Serialize Gold publishers to one owned table.

    A ``file://`` warehouse uses an O_EXCL lock file. An Ozone/S3 warehouse
    serializes with a conditionally-created lock object (If-None-Match), the
    same single-publisher invariant as the Silver publication lock.
    """
    import time
    uri = urlsplit(warehouse)
    if uri.scheme in ('s3', 's3a', 'o3fs'):
        bucket = lock_bucket or uri.netloc
        if uri.scheme == 'o3fs' and not lock_bucket:
            raise ValueError('gold:o3fs_warehouse_requires_lock_bucket')
        if s3_client is None:
            raise ValueError('gold:s3_warehouse_requires_s3_client')
        if not lock_key:
            raise ValueError('gold:s3_lock_key_required')
        import botocore.exceptions
        deadline = time.time() + int(os.environ.get('SILVER_V2_LOCK_WAIT_SECONDS', '30'))
        while True:
            try:
                s3_client.put_object(Bucket=bucket, Key=lock_key,
                                     Body=json.dumps({'owner': GOLD_VERSION}).encode(),
                                     IfNoneMatch='*')
                break
            except botocore.exceptions.ClientError:
                if time.time() >= deadline:
                    raise RuntimeError('gold:s3_writer_lock_in_use_keep_for_inspection')
                time.sleep(1)
        try:
            yield
        except BaseException:
            # An uncertain commit is not a failure acknowledgement. Keep the
            # lock object for explicit inspection/reconciliation; never auto-delete.
            raise
        else:
            s3_client.delete_object(Bucket=bucket, Key=lock_key)
        return
    if uri.scheme != 'file' or uri.netloc not in ('', 'localhost'):
        # Unsupported scheme fails closed: an Iceberg commit is not a global
        # transaction and remote locking must be explicit.
        raise ValueError('gold:only_file_or_s3_warehouse_supported')
    folder = Path(unquote(uri.path)).resolve()
    folder.mkdir(parents=True, exist_ok=True)
    lock = folder / '.gold-v1-publisher.lock'
    fd = os.open(lock, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)
    try:
        os.write(fd, json.dumps({'pid': os.getpid(), 'owner': GOLD_VERSION}).encode())
        os.fsync(fd)
    finally:
        os.close(fd)
    try:
        yield
    except BaseException:
        # An uncertain commit retains the lock for explicit reconciliation.
        raise
    else:
        lock.unlink()


def publish(spark, table, warehouse, rows, gold_policy, source_snapshot_id,
            source_policy_hash, expected_snapshot=None, s3_client=None, s3_lock_key=None,
            s3_lock_bucket=None):
    """Publish/reconcile one atomic Gold publication table."""
    plan = rows if hasattr(rows, 'groupBy') else spark.createDataFrame(rows)
    duplicate_keys = (plan.groupBy('dataset_name', 'row_key').count()
                      .where('count <> 1').limit(10).collect())
    if duplicate_keys:
        from pyspark.sql import functions as F
        key_rows = [(row['dataset_name'], row['row_key']) for row in duplicate_keys]
        key_frame = spark.createDataFrame(key_rows, ['dataset_name', 'row_key'])
        samples = (plan.join(key_frame, ['dataset_name', 'row_key'], 'inner')
                   .select('dataset_name', 'row_key',
                           F.get_json_object('payload_json', '$.product_key').alias('product_key'),
                           F.get_json_object('payload_json', '$.spec_name').alias('spec_name'),
                           F.get_json_object('payload_json', '$.attribute_key').alias('attribute_key'),
                           F.get_json_object('payload_json', '$.raw_value').alias('raw_value'),
                           F.get_json_object('payload_json', '$.observation_id').alias('observation_id'))
                   .limit(20).collect())
        details = json.dumps([row.asDict() for row in samples], ensure_ascii=False)
        raise ValueError('gold:duplicate_publication_row_key:' + details)
    with writer_lock(warehouse, s3_client=s3_client, lock_key=s3_lock_key,
                     lock_bucket=s3_lock_bucket):
        exists = spark.catalog.tableExists(table)
        if exists:
            props = {r['key']: r['value'] for r in spark.sql(f'SHOW TBLPROPERTIES {table}').collect()}
            if props.get('gold.owner') != GOLD_VERSION or props.get('gold.policy_hash') != gold_policy:
                raise RuntimeError('gold:table_not_owned_or_policy_changed_use_new_namespace')
            actual_snapshot = _snapshot_id(spark, table)
            if expected_snapshot is not None and actual_snapshot != expected_snapshot:
                raise RuntimeError('gold:base_snapshot_changed_replan')
            previous = spark.table(table)
            plan_keys = plan.select('dataset_name', 'row_key', 'payload_hash').dropDuplicates()
            previous_keys = previous.select('dataset_name', 'row_key', 'payload_hash').dropDuplicates()
            changes = plan_keys.join(previous_keys,
                ['dataset_name', 'row_key', 'payload_hash'], 'left_anti')
            if not changes.limit(1).count():
                _reconcile(spark, table, plan)
                return 'IDEMPOTENT_RECONCILED_NO_WRITE', _snapshot_id(spark, table)
            plan.createOrReplaceTempView('_gold_v1_plan')
            spark.sql(f'''MERGE INTO {table} target USING _gold_v1_plan source
                ON target.dataset_name = source.dataset_name AND target.row_key = source.row_key
                WHEN MATCHED AND target.payload_hash <> source.payload_hash THEN UPDATE SET *
                WHEN NOT MATCHED THEN INSERT *''')
        else:
            catalog, namespace, _ = table.split('.')
            spark.sql(f'CREATE NAMESPACE IF NOT EXISTS {catalog}.{namespace}')
            (plan.writeTo(table).using('iceberg').tableProperty('format-version', '2')
             .tableProperty('gold.owner', GOLD_VERSION)
             .tableProperty('gold.policy_hash', gold_policy)
             .tableProperty('gold.source_snapshot_id', str(source_snapshot_id))
             .create())
        _reconcile(spark, table, plan)
        return 'COMMITTED_AND_RECONCILED_SINGLE_TABLE', _snapshot_id(spark, table)


def _reconcile(spark, table, expected):
    """Reconcile with anti-joins; avoid exceptAll optimizer issues on O3FS."""
    from pyspark.sql import functions as F
    expected_keys = expected.select('dataset_name', 'row_key', 'payload_hash').dropDuplicates()
    actual_keys = spark.table(table).select('dataset_name', 'row_key', 'payload_hash').dropDuplicates()
    missing = expected_keys.join(actual_keys, ['dataset_name', 'row_key', 'payload_hash'], 'left_anti').limit(1).count()
    unexpected = actual_keys.join(expected_keys, ['dataset_name', 'row_key', 'payload_hash'], 'left_anti').limit(1).count()
    if missing or unexpected:
        raise RuntimeError('gold:post_commit_payload_reconciliation_failed_keep_lock')


def run(args):
    source = silver_table(args.silver_catalog, args.silver_namespace, args.silver_table)
    target = validate_namespace(args.gold_catalog, args.gold_namespace)
    spark = _spark_session(args)
    spark.sparkContext.setLogLevel('WARN')
    print(json.dumps({'phase': 'SPARK_SESSION_READY', 'source': source, 'target': target}, ensure_ascii=False), flush=True)
    observations = None
    try:
        print(json.dumps({'phase': 'READ_SILVER_SNAPSHOT'}, ensure_ascii=False), flush=True)
        actual_source_snapshot = _snapshot_id(spark, source)
        if args.snapshot_id is not None and actual_source_snapshot != args.snapshot_id:
            raise RuntimeError('gold:requested_snapshot_is_not_current_main')
        source_snapshot = args.snapshot_id or actual_source_snapshot
        source_frame = spark.read.option('snapshot-id', str(source_snapshot)).table(source)
        source_policies = [r['policy_hash'] for r in source_frame.select('policy_hash').distinct().collect()]
        if len(source_policies) != 1:
            raise RuntimeError('gold:mixed_or_missing_silver_policy')
        source_policy = source_policies[0]
        # Filter at the Silver atomic store boundary and compute the counts in
        # one scan. Cache only eligible observations on local disk so uniqueness
        # validation and the Gold transform do not reread O3FS repeatedly.
        from pyspark import StorageLevel
        from pyspark.sql import functions as F
        all_observations = source_frame.where("record_type = 'OBSERVATION'")
        valid = F.col('valid') == F.lit(True)
        verified = F.col('identity_status') == F.lit('VERIFIED')
        print(json.dumps({'phase': 'COUNT_SILVER_OBSERVATIONS'}, ensure_ascii=False), flush=True)
        stats = all_observations.agg(
            F.count(F.lit(1)).alias('total'),
            F.sum(F.when(F.col('valid').isNull() | (F.col('valid') == F.lit(False)), 1).otherwise(0)).alias('invalid'),
            F.sum(F.when(valid & (F.col('identity_status').isNull() | (F.col('identity_status') != 'VERIFIED')), 1).otherwise(0)).alias('unverified_identity'),
            F.sum(F.when(valid & verified, 1).otherwise(0)).alias('eligible'),
            F.sum(F.when(valid & verified & (F.col('is_current') == F.lit(True)), 1)
                  .otherwise(0)).alias('current')).first()
        total_silver_observations = int(stats['total'] or 0)
        excluded_invalid_observations = int(stats['invalid'] or 0)
        excluded_unverified_identity_observations = int(stats['unverified_identity'] or 0)
        expected_eligible = int(stats['eligible'] or 0)
        expected_current_products = int(stats['current'] or 0)
        observations = all_observations.where(
            "valid = true AND identity_status = 'VERIFIED'").persist(StorageLevel.DISK_ONLY)
        total_observations = observations.count()
        if total_observations != expected_eligible:
            raise RuntimeError('gold:eligible_observation_count_mismatch')
        if observations.select('observation_id').distinct().count() != total_observations:
            raise RuntimeError('gold:duplicate_verified_observation_id')
        max_observations = int(os.environ.get('GOLD_MAX_OBSERVATIONS', '300000'))
        if total_observations == 0:
            raise RuntimeError('gold:no_verified_valid_observations')
        if total_observations > max_observations:
            raise RuntimeError('gold:observation_limit_exceeded:%d>%d' % (total_observations,
                                                                         max_observations))
        config_path = args.config or Path(__file__).parents[2] / 'config' / 'gold_v1.json'
        gold_policy = policy_hash(config_path, source_policy, source_snapshot)
        # Per-listing Gold derivation runs on the executors (groupBy + mapGroups),
        # so 100k+ full observation rows never collect into the driver. Only the
        # compact per-listing results cross the wire; frames are merged locally.
        config_obj = json.loads(Path(args.silver_config).read_text())
        print(json.dumps({'phase': 'TRANSFORM_LISTINGS', 'eligible': total_observations}, ensure_ascii=False), flush=True)
        listing_outcomes = _executor_listing_results(
            observations, source_snapshot, source_policy, config_obj)
        gold_current_products = listing_outcomes.map(
            lambda result: 1 if result['product'].get('is_current') else 0).sum()
        if gold_current_products != expected_current_products:
            raise RuntimeError('gold:current_product_count_reconciliation_failed:%d!=%d' %
                               (gold_current_products, expected_current_products))
        publication_rows = _serialize_rows_distributed(
            listing_outcomes, config_obj, source_snapshot, source_policy, gold_policy, spark)
        # Dimension rows are repeated by design across listing outcomes; facts
        # and product rows must remain unique and are checked strictly in publish.
        dimension_datasets = ['dim_date', 'dim_category', 'dim_retailer', 'dim_product_group']
        dimensions = publication_rows.where(F.col('dataset_name').isin(dimension_datasets))
        other_rows = publication_rows.where(~F.col('dataset_name').isin(dimension_datasets))
        dimensions = dimensions.dropDuplicates(['dataset_name', 'row_key'])
        publication_rows = dimensions.unionByName(other_rows)
        publication_row_count = publication_rows.count()
        print(json.dumps({'phase': 'PUBLISH_GOLD', 'rows': publication_row_count}, ensure_ascii=False), flush=True)
        status, snapshot = publish(spark, target, args.warehouse, publication_rows,
                                   gold_policy, source_snapshot, source_policy,
                                   s3_client=_s3_lock_client(args.warehouse),
                                   s3_lock_key=_s3_lock_key(target),
                                   s3_lock_bucket=_s3_lock_bucket(args.warehouse))
        report = {'status': status, 'gold_table': target, 'gold_snapshot_id': snapshot,
                  'gold_policy_hash': gold_policy, 'silver_table': source,
                  'silver_snapshot_id': source_snapshot, 'silver_policy_hash': source_policy,
                  'silver_observations_total': total_silver_observations,
                  'gold_valid_observations': total_observations,
                  'silver_current_products': expected_current_products,
                  'gold_current_products': gold_current_products,
                  'excluded_invalid_observations': excluded_invalid_observations,
                  'excluded_unverified_identity_observations': excluded_unverified_identity_observations,
                  'datasets': {r['dataset_name']: r['count'] for r in publication_rows.groupBy('dataset_name').count().collect()},
                  'product_group_identity_status': 'PROVISIONAL',
                  'scope': 'Silver snapshot as-of; verified identities only; product groups are provisional; '
                           'not live inventory; recommendation, embedding and webui outputs intentionally absent'}
        args.output.mkdir(parents=True, exist_ok=False)
        (args.output / 'gold_execution_report.json').write_text(json.dumps(report, indent=2), encoding='utf-8')
        # Deterministic frame dump for the host-side Supabase exporter.
        frame_dump = {'gold_snapshot_id': int(snapshot),
                       'publication_row_count': publication_row_count,
                       'dataset_counts': report['datasets'],
                       'source_snapshot_id': int(source_snapshot),
                       'observed_at_timezone': 'UTC',
                       'source_policy_hash': source_policy, 'gold_policy_hash': gold_policy,
                       'dataset_counts': report['datasets'],
                       'publication_row_count': publication_row_count}
        with (args.output / 'gold_frames.json').open('w', encoding='utf-8') as handle:
            json.dump(frame_dump, handle, default=str, ensure_ascii=False, sort_keys=True)
        _write_full_export(
            publication_rows, args.output / 'ai_recommendation_export.json',
            target, snapshot, source_snapshot, source_policy, gold_policy)
        print(json.dumps(report, ensure_ascii=False), flush=True)
        return report
    finally:
        if observations is not None:
            observations.unpersist(blocking=False)
        spark.stop()
