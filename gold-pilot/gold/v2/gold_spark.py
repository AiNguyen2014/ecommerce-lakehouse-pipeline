
"""Spark/Iceberg Gold orchestration.

Reads one pinned Silver publication_v2 snapshot, derives deterministic Gold
records, and publishes one atomic Gold publication_v1 Iceberg table.

Gold policy identity is independent of Silver snapshot lineage:
- gold_policy_hash: Gold code + Gold configuration + Silver policy.
- source_snapshot_id: the exact Silver snapshot used by this run.

The output export contains the current run's publication rows only.
"""

from __future__ import annotations

import hashlib
import json
import os
import re
import time
from contextlib import contextmanager
from pathlib import Path
from urllib.parse import unquote, urlsplit

from . import gold_transform, gold_keys


GOLD_VERSION = "gold-v1"

DATASETS = [
    "dim_product",
    "product_listing",
    "fact_product_listing",
    "fact_product_specification",
    "fact_product_rating",
    "dim_product_group",
    "dim_category",
    "dim_retailer",
    "dim_date",
]

KEY_FIELDS = {
    "dim_date": "date_key",
    "dim_category": "category_key",
    "dim_retailer": "retailer_key",
    "dim_product_group": "product_group_key",
    "dim_product": "product_key",
    "product_listing": "listing_key",
    "fact_product_listing": "listing_observation_key",
    "fact_product_specification": "product_spec_key",
    "fact_product_rating": "rating_key",
}

DIMENSION_DATASETS = [
    "dim_date",
    "dim_category",
    "dim_retailer",
    "dim_product_group",
]


# ---------------------------------------------------------------------
# Namespaces and policy identity
# ---------------------------------------------------------------------

def validate_namespace(catalog, namespace):
    if not isinstance(catalog, str) or not re.fullmatch(
        r"[A-Za-z][A-Za-z0-9_]*", catalog
    ):
        raise ValueError("gold:invalid_catalog")

    if not isinstance(namespace, str) or not re.fullmatch(
        r"gold_v1_(?:test|prod)(?:_[A-Za-z0-9_]+)?", namespace
    ):
        raise ValueError("gold:isolated_gold_v1_namespace_required")

    return f"{catalog}.{namespace}.publication_v1"


def silver_table(catalog, namespace, table="publication_v2"):
    if not isinstance(catalog, str) or not re.fullmatch(
        r"[A-Za-z][A-Za-z0-9_]*", catalog
    ):
        raise ValueError("gold:invalid_silver_catalog")

    if not isinstance(namespace, str) or not re.fullmatch(
        r"silver_v2_prod(?:_[A-Za-z0-9_]+)?", namespace
    ):
        raise ValueError("gold:production_silver_namespace_required")

    if table != "publication_v2":
        raise ValueError("gold:publication_v2_required")

    return f"{catalog}.{namespace}.{table}"


def _file_sha256(path):
    path = Path(path)

    if not path.is_file():
        raise FileNotFoundError(f"gold:policy_file_missing:{path}")

    return hashlib.sha256(path.read_bytes()).hexdigest()


def policy_hash(config_path, silver_config_path, source_policy_hash):
    """Stable Gold transformation-policy hash.

    Deliberately excludes source_snapshot_id. Snapshot lineage is stored
    separately and must not change table ownership on every Silver publish.
    """

    if not source_policy_hash:
        raise ValueError("gold:source_policy_hash_missing")

    code_files = sorted(Path(__file__).parent.glob("*.py"))

    if not code_files:
        raise RuntimeError("gold:gold_code_files_missing")

    code_hashes = {
        path.name: _file_sha256(path)
        for path in code_files
    }

    payload = {
        "version": GOLD_VERSION,
        "gold_config_sha256": _file_sha256(config_path),
        "silver_transform_config_sha256": _file_sha256(
            silver_config_path
        ),
        "gold_code_sha256": code_hashes,
        "source_policy_hash": source_policy_hash,
    }

    canonical = json.dumps(
        payload,
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
    ).encode("utf-8")

    return hashlib.sha256(canonical).hexdigest()


# ---------------------------------------------------------------------
# Spark / Iceberg configuration
# ---------------------------------------------------------------------

def _snapshot_id(spark, table):
    rows = spark.sql(
        f"SELECT snapshot_id FROM {table}.refs WHERE name = 'main'"
    ).collect()

    if not rows or rows[0]["snapshot_id"] is None:
        raise RuntimeError("gold:Silver_refs_main_missing")

    return int(rows[0]["snapshot_id"])


def _catalog_session_configs(catalog, warehouse):
    uri = urlsplit(warehouse)

    if uri.scheme in ("s3", "s3a"):
        endpoint = os.environ.get(
            "OZONE_S3_ENDPOINT",
            "http://ozone-s3g:9878",
        )
        region = os.environ.get("OZONE_S3_REGION", "us-east-1")

        if not (
            os.environ.get("AWS_ACCESS_KEY_ID")
            and os.environ.get("AWS_SECRET_ACCESS_KEY")
        ):
            raise RuntimeError("gold:preflight_s3_credentials_missing")

        return [
            (
                f"spark.sql.catalog.{catalog}",
                "org.apache.iceberg.spark.SparkCatalog",
            ),
            (f"spark.sql.catalog.{catalog}.type", "hadoop"),
            (f"spark.sql.catalog.{catalog}.warehouse", warehouse),
            (
                f"spark.sql.catalog.{catalog}.io-impl",
                "org.apache.iceberg.aws.s3.S3FileIO",
            ),
            (f"spark.sql.catalog.{catalog}.s3.endpoint", endpoint),
            (f"spark.sql.catalog.{catalog}.s3.path-style-access", "true"),
            (f"spark.sql.catalog.{catalog}.s3.region", region),
        ]

    if uri.scheme == "o3fs":
        return [
            (
                f"spark.sql.catalog.{catalog}",
                "org.apache.iceberg.spark.SparkCatalog",
            ),
            (f"spark.sql.catalog.{catalog}.type", "hadoop"),
            (f"spark.sql.catalog.{catalog}.warehouse", warehouse),
            (
                "spark.hadoop.fs.o3fs.impl",
                "org.apache.hadoop.fs.ozone.OzoneFileSystem",
            ),
            (
                "spark.hadoop.ozone.om.address",
                os.environ.get("OZONE_OM_ADDRESS", "om"),
            ),
            (
                "spark.hadoop.ozone.replication",
                os.environ.get("OZONE_REPLICATION", "1"),
            ),
        ]

    if uri.scheme == "file":
        return [
            (
                f"spark.sql.catalog.{catalog}",
                "org.apache.iceberg.spark.SparkCatalog",
            ),
            (f"spark.sql.catalog.{catalog}.type", "hadoop"),
            (f"spark.sql.catalog.{catalog}.warehouse", warehouse),
        ]

    raise ValueError(
        f"gold:unsupported_warehouse_scheme:{uri.scheme}"
    )


def _spark_session(args):
    from pyspark.sql import SparkSession

    builder = SparkSession.builder.appName("Atomic-Gold-V1")

    if args.spark_master:
        builder = builder.master(args.spark_master)

    for catalog, warehouse in (
        (args.silver_catalog, args.silver_warehouse),
        (args.gold_catalog, args.warehouse),
    ):
        for key, value in _catalog_session_configs(
            catalog, warehouse
        ):
            builder = builder.config(key, value)

    partitions = os.environ.get("GOLD_SHUFFLE_PARTITIONS", "8")

    return (
        builder.config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.ansi.enabled", "true")
        .config(
            "spark.sql.extensions",
            "org.apache.iceberg.spark.extensions."
            "IcebergSparkSessionExtensions",
        )
        .config("spark.sql.shuffle.partitions", partitions)
        .config("spark.default.parallelism", partitions)
        .getOrCreate()
    )


# ---------------------------------------------------------------------
# Distributed listing transformation
# ---------------------------------------------------------------------

def _listing_group_fn(source_snapshot, source_policy, bc_config):
    def per_listing(item):
        key, rows_iter = item
        records = []

        for row in rows_iter:
            data = row.asDict(recursive=True)

            records.append({
                "record_type": "OBSERVATION",
                "observation_id": data["observation_id"],
                "listing_id": key,
                "batch_id": data.get("batch_id"),
                "ingest_date": data.get("ingest_date"),
                "valid": True,
                "is_current": data.get("is_current", False),
                "product": data.get("product"),
            })

        return gold_transform.listing_results(
            key,
            records,
            config=bc_config.value,
            source_snapshot_id=source_snapshot,
            source_policy_hash=source_policy,
        )

    return per_listing


def _executor_listing_results(
    observations,
    source_snapshot,
    source_policy,
    config,
):
    """Group compact observation rows; keep specifications on latest rows."""

    from pyspark.sql import functions as F
    from pyspark.sql.window import Window

    source = observations.where("listing_id IS NOT NULL")

    product = F.col("product")
    history_product = product.dropFields("specifications")

    compact = source.select(
        "listing_id",
        "observation_id",
        "is_current",
        history_product.alias("product_history"),
        F.get_json_object(
            "payload_json", "$.batch_id"
        ).alias("batch_id"),
        F.get_json_object(
            "payload_json", "$.ingest_date"
        ).alias("ingest_date"),
        F.coalesce(
            product["crawler_at"].cast("string"),
            F.lit(""),
        ).alias("_gold_order_time"),
    )

    order = Window.partitionBy("listing_id").orderBy(
        F.col("_gold_order_time").desc(),
        F.col("observation_id").desc(),
    )

    ranked = compact.withColumn(
        "_gold_latest_rank",
        F.row_number().over(order),
    )

    latest_keys = (
        ranked.where("_gold_latest_rank = 1")
        .select("listing_id", "observation_id")
    )

    latest_specs = source.select(
        "listing_id",
        "observation_id",
        F.col("product.specifications").alias(
            "_gold_specifications"
        ),
    )

    latest_specs = latest_specs.join(
        latest_keys,
        ["listing_id", "observation_id"],
        "inner",
    )

    picked = ranked.join(
        latest_specs,
        ["listing_id", "observation_id"],
        "left",
    )

    product_fields = [
        "source",
        "marketplace",
        "category",
        "item_id",
        "brand",
        "sku",
        "product_name",
        "original_price",
        "discount_percent",
        "price",
        "currency",
        "condition",
        "stock_quantity",
        "description",
        "rating",
        "review_count",
        "is_pre_order",
        "buying_options",
        "image_url",
        "product_url",
        "crawler_at",
    ]

    compact_product = F.struct(
        *[
            F.col("product_history")
            .getField(name)
            .alias(name)
            for name in product_fields
        ],
        F.col("_gold_specifications").alias("specifications"),
    )

    picked = picked.select(
        "listing_id",
        "observation_id",
        "is_current",
        "batch_id",
        "ingest_date",
        compact_product.alias("product"),
    )

    bc_config = observations.sparkSession.sparkContext.broadcast(
        config
    )

    partitions = int(
        os.environ.get("GOLD_SHUFFLE_PARTITIONS", "8")
    )

    grouped = (
        picked.rdd
        .map(lambda row: (row["listing_id"], row))
        .groupByKey(partitions)
    )

    return grouped.map(
        _listing_group_fn(
            source_snapshot,
            source_policy,
            bc_config,
        )
    )


# ---------------------------------------------------------------------
# Gold row serialization
# ---------------------------------------------------------------------

def _serialize_rows(
    frames,
    source_snapshot_id,
    source_policy_hash,
    gold_policy_hash,
):
    rows = []

    for dataset, values in sorted(frames.items()):
        key_field = KEY_FIELDS.get(dataset)

        if key_field is None:
            raise ValueError(f"gold:unknown_dataset:{dataset}")

        for value in values:
            natural = value.get(key_field)

            if natural is None:
                raise ValueError(
                    f"gold:missing_row_key:{dataset}:{key_field}"
                )

            payload = dict(value)
            payload["source_snapshot_id"] = int(
                source_snapshot_id
            )
            payload["source_policy_hash"] = source_policy_hash
            payload["gold_policy_hash"] = gold_policy_hash

            payload_json = json.dumps(
                payload,
                ensure_ascii=False,
                sort_keys=True,
                default=str,
                separators=(",", ":"),
            )

            rows.append({
                "dataset_name": dataset,
                "row_key": str(natural),
                "policy_hash": gold_policy_hash,
                "source_snapshot_id": int(source_snapshot_id),
                "payload_hash": hashlib.sha256(
                    payload_json.encode("utf-8")
                ).hexdigest(),
                "payload_json": payload_json,
            })

    return rows


def _serialize_outcome_partition(
    outcomes,
    config,
    source_snapshot_id,
    source_policy_hash,
    gold_policy_hash,
):
    for outcome in outcomes:
        frames = gold_transform.merge_listing_results(
            [outcome],
            config,
            source_snapshot_id=source_snapshot_id,
            source_policy_hash=source_policy_hash,
        )

        yield from _serialize_rows(
            frames,
            source_snapshot_id,
            source_policy_hash,
            gold_policy_hash,
        )


def _serialize_rows_distributed(
    outcomes,
    config,
    source_snapshot_id,
    source_policy_hash,
    gold_policy_hash,
    spark,
):
    from pyspark.sql import types as T

    rows = outcomes.mapPartitions(
        lambda iterator: _serialize_outcome_partition(
            iterator,
            config,
            source_snapshot_id,
            source_policy_hash,
            gold_policy_hash,
        )
    )

    schema = T.StructType([
        T.StructField("dataset_name", T.StringType(), False),
        T.StructField("row_key", T.StringType(), False),
        T.StructField("policy_hash", T.StringType(), False),
        T.StructField("source_snapshot_id", T.LongType(), False),
        T.StructField("payload_hash", T.StringType(), False),
        T.StructField("payload_json", T.StringType(), False),
    ])

    return spark.createDataFrame(rows, schema=schema)


def _validate_and_deduplicate_dimensions(publication_rows):
    """Reject conflicting dimension payloads before removing repeats."""

    from pyspark.sql import functions as F

    dimensions = publication_rows.where(
        F.col("dataset_name").isin(DIMENSION_DATASETS)
    )

    other_rows = publication_rows.where(
        ~F.col("dataset_name").isin(DIMENSION_DATASETS)
    )

    conflicts = (
        dimensions
        .groupBy("dataset_name", "row_key")
        .agg(
            F.countDistinct("payload_hash").alias(
                "distinct_payloads"
            )
        )
        .where("distinct_payloads > 1")
        .limit(20)
        .collect()
    )

    if conflicts:
        details = [
            row.asDict()
            for row in conflicts
        ]

        raise ValueError(
            "gold:conflicting_dimension_payloads:"
            + json.dumps(details, ensure_ascii=False)
        )

    dimensions = dimensions.dropDuplicates([
        "dataset_name",
        "row_key",
    ])

    return dimensions.unionByName(other_rows)


# ---------------------------------------------------------------------
# Export
# ---------------------------------------------------------------------

def _write_full_export(
    publication_rows,
    output_path,
    source_gold_table,
    gold_snapshot_id,
    source_snapshot_id,
    source_policy_hash,
    gold_policy_hash,
    generated_from="Gold Spark publication job",
):
    """Stream current publication rows into the canonical JSON export."""

    output_path = Path(output_path)
    output_path.parent.mkdir(parents=True, exist_ok=True)

    temporary_path = output_path.with_suffix(
        output_path.suffix + ".tmp"
    )

    export_meta = {
        "export_type": "gold_ai_recommendation_full",
        "source_gold_table": source_gold_table,
        "gold_snapshot_id": int(gold_snapshot_id),
        "source_snapshot_id": int(source_snapshot_id),
        "source_policy_hash": source_policy_hash,
        "gold_policy_hash": gold_policy_hash,
        "generated_from": generated_from,
        "observed_at_timezone": "UTC",
        "registry_version": None,
        "registry_status": "PENDING_DE_APPROVAL",
        "metadata_semantics": {
            "gold_snapshot_id": (
                "Iceberg snapshot ID of the Gold publication table."
            ),
            "source_snapshot_id": (
                "Iceberg snapshot ID of the Silver source publication."
            ),
        },
    }

    try:
        with temporary_path.open("w", encoding="utf-8") as handle:
            handle.write("{")
            first = True

            for key, value in export_meta.items():
                if not first:
                    handle.write(",")

                json.dump(key, handle, ensure_ascii=False)
                handle.write(":")
                json.dump(
                    value,
                    handle,
                    ensure_ascii=False,
                    separators=(",", ":"),
                )
                first = False

            handle.write(',"datasets":{')

            for dataset_index, dataset in enumerate(DATASETS):
                if dataset_index:
                    handle.write(",")

                json.dump(dataset, handle, ensure_ascii=False)
                handle.write(":[")
                row_first = True
                dataset_rows = (
                    publication_rows
                    .where(publication_rows.dataset_name == dataset)
                    .select("payload_json")
                )
                for row in dataset_rows.toLocalIterator():
                    if not row_first:
                        handle.write(",")
                    payload_json = row["payload_json"]
                    json.loads(payload_json)
                    handle.write(payload_json)
                    row_first = False

                handle.write("]")

            handle.write("}}\n")

        temporary_path.replace(output_path)

    finally:
        if temporary_path.exists():
            temporary_path.unlink()


# ---------------------------------------------------------------------
# Publication lock
# ---------------------------------------------------------------------

def _s3_lock_key(table):
    catalog, namespace, _ = table.split(".")
    return (
        f"gold-v1/{catalog}.{namespace}.publication.lock"
    )


def _s3_lock_bucket(warehouse):
    uri = urlsplit(warehouse)

    if uri.scheme != "o3fs":
        return None

    configured = os.environ.get("GOLD_O3FS_LOCK_BUCKET")

    if configured:
        return configured

    # o3fs://lakehouse-gold.s3v/path -> lakehouse-gold
    authority = uri.netloc

    if not authority.endswith(".s3v"):
        raise RuntimeError(
            "gold:cannot_derive_o3fs_lock_bucket"
        )

    bucket = authority[:-4]

    if not bucket:
        raise RuntimeError(
            "gold:empty_o3fs_lock_bucket"
        )

    return bucket


def _s3_lock_client(warehouse):
    uri = urlsplit(warehouse)

    if uri.scheme not in ("s3", "s3a", "o3fs"):
        return None

    import boto3
    from botocore.config import Config

    access_key = os.environ.get("AWS_ACCESS_KEY_ID")
    secret_key = os.environ.get("AWS_SECRET_ACCESS_KEY")

    if not access_key or not secret_key:
        raise RuntimeError(
            "gold:o3fs_lock_requires_s3g_credentials"
        )

    endpoint = os.environ.get(
        "OZONE_S3_ENDPOINT",
        "http://ozone-s3g:9878",
    )

    return boto3.client(
        "s3",
        endpoint_url=endpoint,
        region_name=os.environ.get(
            "OZONE_S3_REGION", "us-east-1"
        ),
        aws_access_key_id=access_key,
        aws_secret_access_key=secret_key,
        config=Config(
            s3={"addressing_style": "path"},
            signature_version="s3v4",
        ),
    )


@contextmanager
def writer_lock(
    warehouse,
    s3_client=None,
    lock_key=None,
    lock_bucket=None,
):
    """Serialize publishers to the same Gold table."""

    uri = urlsplit(warehouse)

    if uri.scheme in ("s3", "s3a", "o3fs"):
        bucket = lock_bucket or uri.netloc

        if not bucket:
            raise ValueError(
                "gold:s3_warehouse_requires_bucket"
            )

        if s3_client is None:
            raise ValueError(
                "gold:s3_warehouse_requires_s3_client"
            )

        if not lock_key:
            raise ValueError(
                "gold:s3_lock_key_required"
            )

        import botocore.exceptions

        wait_seconds = int(
            os.environ.get(
                "GOLD_LOCK_WAIT_SECONDS", "30"
            )
        )

        deadline = time.time() + wait_seconds

        while True:
            try:
                s3_client.put_object(
                    Bucket=bucket,
                    Key=lock_key,
                    Body=json.dumps({
                        "owner": GOLD_VERSION,
                        "created_at_epoch": int(time.time()),
                    }).encode("utf-8"),
                    IfNoneMatch="*",
                )
                break

            except botocore.exceptions.ClientError as exc:
                response = exc.response or {}
                error = response.get("Error", {})
                metadata = response.get("ResponseMetadata", {})
                status = metadata.get("HTTPStatusCode")
                code = error.get("Code")

                # Only retry an actual lock collision.
                if status not in (409, 412) and code not in (
                    "PreconditionFailed",
                    "ConditionalRequestConflict",
                ):
                    raise

                if time.time() >= deadline:
                    raise RuntimeError(
                        "gold:s3_writer_lock_in_use_keep_for_inspection"
                    ) from exc

                time.sleep(1)

        try:
            yield

        except BaseException:
            # Keep lock after uncertain commit/failure for manual inspection.
            raise

        else:
            s3_client.delete_object(
                Bucket=bucket,
                Key=lock_key,
            )

        return

    if uri.scheme != "file" or uri.netloc not in (
        "",
        "localhost",
    ):
        raise ValueError(
            "gold:only_file_or_s3_warehouse_supported"
        )

    folder = Path(unquote(uri.path)).resolve()
    folder.mkdir(parents=True, exist_ok=True)

    lock = folder / ".gold-v1-publisher.lock"

    fd = os.open(
        lock,
        os.O_CREAT | os.O_EXCL | os.O_WRONLY,
        0o600,
    )

    try:
        os.write(
            fd,
            json.dumps({
                "pid": os.getpid(),
                "owner": GOLD_VERSION,
            }).encode("utf-8"),
        )
        os.fsync(fd)

    finally:
        os.close(fd)

    try:
        yield

    except BaseException:
        raise

    else:
        lock.unlink()


# ---------------------------------------------------------------------
# Publication and reconciliation
# ---------------------------------------------------------------------

def _publication_matches(spark, table, expected):
    """Return True only when expected and actual rows match exactly."""

    actual = spark.table(table)

    expected_keys = expected.select(
        "dataset_name",
        "row_key",
        "payload_hash",
    ).dropDuplicates()

    actual_keys = actual.select(
        "dataset_name",
        "row_key",
        "payload_hash",
    ).dropDuplicates()

    missing = (
        expected_keys
        .join(
            actual_keys,
            ["dataset_name", "row_key", "payload_hash"],
            "left_anti",
        )
        .limit(1)
        .count()
    )

    unexpected = (
        actual_keys
        .join(
            expected_keys,
            ["dataset_name", "row_key", "payload_hash"],
            "left_anti",
        )
        .limit(1)
        .count()
    )

    return missing == 0 and unexpected == 0


def _reconcile(spark, table, expected):
    if not _publication_matches(spark, table, expected):
        raise RuntimeError(
            "gold:post_commit_payload_reconciliation_failed"
        )


def publish(
    spark,
    table,
    warehouse,
    rows,
    gold_policy,
    source_snapshot_id,
    source_policy_hash,
    expected_snapshot=None,
    s3_client=None,
    s3_lock_key=None,
    s3_lock_bucket=None,
):
    """Publish the complete current Gold snapshot atomically."""

    plan = (
        rows
        if hasattr(rows, "groupBy")
        else spark.createDataFrame(rows)
    )

    duplicate_keys = (
        plan.groupBy("dataset_name", "row_key")
        .count()
        .where("count <> 1")
        .limit(10)
        .collect()
    )

    if duplicate_keys:
        details = [
            row.asDict()
            for row in duplicate_keys
        ]

        raise ValueError(
            "gold:duplicate_publication_row_key:"
            + json.dumps(details, ensure_ascii=False)
        )

    with writer_lock(
        warehouse,
        s3_client=s3_client,
        lock_key=s3_lock_key,
        lock_bucket=s3_lock_bucket,
    ):
        exists = spark.catalog.tableExists(table)

        if exists:
            properties = {
                row["key"]: row["value"]
                for row in spark.sql(
                    f"SHOW TBLPROPERTIES {table}"
                ).collect()
            }

            if properties.get("gold.owner") != GOLD_VERSION:
                raise RuntimeError(
                    "gold:table_not_owned_by_gold_v1"
                )

            existing_policy = properties.get(
                "gold.policy_hash"
            )

            if existing_policy != gold_policy:
                raise RuntimeError(
                    "gold:table_policy_changed_use_new_namespace"
                )

            actual_snapshot = _snapshot_id(spark, table)

            if (
                expected_snapshot is not None
                and actual_snapshot != expected_snapshot
            ):
                raise RuntimeError(
                    "gold:base_snapshot_changed_replan"
                )

            # If the entire current publication is already present,
            # avoid creating an unnecessary Iceberg snapshot.
            if _publication_matches(spark, table, plan):
                _reconcile(spark, table, plan)

                return (
                    "IDEMPOTENT_RECONCILED_NO_WRITE",
                    actual_snapshot,
                )

            # Gold is a complete snapshot publication, not an append-only
            # history table. Replace the table data atomically so rows that
            # disappeared from the new source snapshot do not remain stale.
            #
            # Iceberg retains table properties and commits a new snapshot.
            from pyspark.sql import functions as F

            plan.writeTo(table).overwrite(F.lit(True))

        else:
            catalog, namespace, _ = table.split(".")

            spark.sql(
                f"CREATE NAMESPACE IF NOT EXISTS "
                f"{catalog}.{namespace}"
            )

            (
                plan.writeTo(table)
                .using("iceberg")
                .tableProperty("format-version", "2")
                .tableProperty("gold.owner", GOLD_VERSION)
                .tableProperty("gold.policy_hash", gold_policy)
                .tableProperty(
                    "gold.source_policy_hash",
                    source_policy_hash,
                )
                .tableProperty(
                    "gold.source_snapshot_id",
                    str(source_snapshot_id),
                )
                .create()
            )

        _reconcile(spark, table, plan)

        return (
            "COMMITTED_AND_RECONCILED_SINGLE_TABLE",
            _snapshot_id(spark, table),
        )


# ---------------------------------------------------------------------
# Main orchestration
# ---------------------------------------------------------------------

def run(args):
    source = silver_table(
        args.silver_catalog,
        args.silver_namespace,
        args.silver_table,
    )

    target = validate_namespace(
        args.gold_catalog,
        args.gold_namespace,
    )

    # Resolve configs before creating Spark or committing anything.
    config_path = (
        Path(args.config)
        if args.config
        else Path(__file__).parents[2]
        / "config"
        / "gold_v1.json"
    )

    silver_config_path = Path(args.silver_config)

    if not config_path.is_file():
        raise FileNotFoundError(
            f"gold:gold_config_missing:{config_path}"
        )

    if not silver_config_path.is_file():
        raise FileNotFoundError(
            f"gold:silver_transform_config_missing:{silver_config_path}"
        )

    config_obj = json.loads(
        silver_config_path.read_text(encoding="utf-8")
    )

    if not isinstance(config_obj, dict):
        raise ValueError(
            "gold:silver_transform_config_must_be_object"
        )

    # Output must be a fresh directory for this run.
    output_root = Path(args.output)

    if output_root.exists():
        raise FileExistsError(
            f"gold:output_directory_already_exists:{output_root}"
        )

    output_root.mkdir(parents=True, exist_ok=False)
    # The Spark container runs as UID 185 while Airflow post-publication
    # validation runs as UID 50000. This is a shared report mount, not a
    # credential/data store; make only this fresh run directory writable by
    # both sides without changing any existing output.
    output_root.chmod(0o777)

    spark = _spark_session(args)
    spark.sparkContext.setLogLevel("WARN")

    print(
        json.dumps({
            "phase": "SPARK_SESSION_READY",
            "source": source,
            "target": target,
            "output": str(output_root),
        }, ensure_ascii=False),
        flush=True,
    )

    observations = None

    try:
        # ---------------------------------------------------------
        # Read and pin Silver main snapshot
        # ---------------------------------------------------------

        print(
            json.dumps({
                "phase": "READ_SILVER_SNAPSHOT",
            }),
            flush=True,
        )

        actual_source_snapshot = _snapshot_id(
            spark,
            source,
        )

        if (
            args.snapshot_id is not None
            and actual_source_snapshot != args.snapshot_id
        ):
            raise RuntimeError(
                "gold:requested_snapshot_is_not_current_main"
            )

        source_snapshot = (
            args.snapshot_id
            if args.snapshot_id is not None
            else actual_source_snapshot
        )

        source_frame = (
            spark.read
            .option("snapshot-id", str(source_snapshot))
            .table(source)
        )

        source_policies = [
            row["policy_hash"]
            for row in (
                source_frame
                .select("policy_hash")
                .distinct()
                .collect()
            )
        ]

        if (
            len(source_policies) != 1
            or not source_policies[0]
        ):
            raise RuntimeError(
                "gold:mixed_or_missing_silver_policy"
            )

        source_policy = source_policies[0]

        # ---------------------------------------------------------
        # Count and filter Silver observations
        # ---------------------------------------------------------

        from pyspark import StorageLevel
        from pyspark.sql import functions as F

        all_observations = source_frame.where(
            "record_type = 'OBSERVATION'"
        )

        valid = F.col("valid") == F.lit(True)
        verified = (
            F.col("identity_status") == F.lit("VERIFIED")
        )

        print(
            json.dumps({
                "phase": "COUNT_SILVER_OBSERVATIONS",
            }),
            flush=True,
        )

        stats = all_observations.agg(
            F.count(F.lit(1)).alias("total"),

            F.sum(
                F.when(
                    F.col("valid").isNull()
                    | (F.col("valid") == F.lit(False)),
                    1,
                ).otherwise(0)
            ).alias("invalid"),

            F.sum(
                F.when(
                    valid
                    & (
                        F.col("identity_status").isNull()
                        | (
                            F.col("identity_status")
                            != F.lit("VERIFIED")
                        )
                    ),
                    1,
                ).otherwise(0)
            ).alias("unverified_identity"),

            F.sum(
                F.when(
                    valid & verified,
                    1,
                ).otherwise(0)
            ).alias("eligible"),

            F.sum(
                F.when(
                    valid
                    & verified
                    & (F.col("is_current") == F.lit(True)),
                    1,
                ).otherwise(0)
            ).alias("current"),
        ).first()

        total_silver_observations = int(
            stats["total"] or 0
        )

        excluded_invalid_observations = int(
            stats["invalid"] or 0
        )

        excluded_unverified_identity_observations = int(
            stats["unverified_identity"] or 0
        )

        expected_eligible = int(
            stats["eligible"] or 0
        )

        expected_current_products = int(
            stats["current"] or 0
        )

        observations = (
            all_observations
            .where(
                "valid = true AND identity_status = 'VERIFIED'"
            )
            .persist(StorageLevel.DISK_ONLY)
        )

        total_observations = observations.count()

        if total_observations != expected_eligible:
            raise RuntimeError(
                "gold:eligible_observation_count_mismatch"
            )

        distinct_observation_ids = (
            observations
            .select("observation_id")
            .distinct()
            .count()
        )

        if distinct_observation_ids != total_observations:
            raise RuntimeError(
                "gold:duplicate_verified_observation_id"
            )

        max_observations = int(
            os.environ.get(
                "GOLD_MAX_OBSERVATIONS",
                "300000",
            )
        )

        if total_observations == 0:
            raise RuntimeError(
                "gold:no_verified_valid_observations"
            )

        if total_observations > max_observations:
            raise RuntimeError(
                "gold:observation_limit_exceeded:"
                f"{total_observations}>{max_observations}"
            )

        # ---------------------------------------------------------
        # Stable Gold policy identity
        # ---------------------------------------------------------

        gold_policy = policy_hash(
            config_path,
            silver_config_path,
            source_policy,
        )

        # ---------------------------------------------------------
        # Transform listings on executors
        # ---------------------------------------------------------

        print(
            json.dumps({
                "phase": "TRANSFORM_LISTINGS",
                "eligible": total_observations,
                "source_snapshot_id": source_snapshot,
                "gold_policy_hash": gold_policy,
            }, ensure_ascii=False),
            flush=True,
        )

        listing_outcomes = _executor_listing_results(
            observations,
            source_snapshot,
            source_policy,
            config_obj,
        )

        gold_current_products = listing_outcomes.map(
            lambda result: (
                1
                if result["product"].get("is_current")
                else 0
            )
        ).sum()

        if gold_current_products != expected_current_products:
            raise RuntimeError(
                "gold:current_product_count_reconciliation_failed:"
                f"{gold_current_products}!={expected_current_products}"
            )

        publication_rows = _serialize_rows_distributed(
            listing_outcomes,
            config_obj,
            source_snapshot,
            source_policy,
            gold_policy,
            spark,
        )

        publication_rows = (
            _validate_and_deduplicate_dimensions(
                publication_rows
            )
        )

        publication_row_count = publication_rows.count()

        if publication_row_count == 0:
            raise RuntimeError(
                "gold:empty_publication"
            )

        # ---------------------------------------------------------
        # Publish one atomic Gold table
        # ---------------------------------------------------------

        print(
            json.dumps({
                "phase": "PUBLISH_GOLD",
                "rows": publication_row_count,
            }),
            flush=True,
        )

        status, snapshot = publish(
            spark,
            target,
            args.warehouse,
            publication_rows,
            gold_policy,
            source_snapshot,
            source_policy,
            s3_client=_s3_lock_client(args.warehouse),
            s3_lock_key=_s3_lock_key(target),
            s3_lock_bucket=_s3_lock_bucket(args.warehouse),
        )

        # ---------------------------------------------------------
        # Dataset counts: always include all nine datasets
        # ---------------------------------------------------------

        actual_dataset_counts = {
            row["dataset_name"]: int(row["count"])
            for row in (
                publication_rows
                .groupBy("dataset_name")
                .count()
                .collect()
            )
        }

        dataset_counts = {
            dataset: actual_dataset_counts.get(dataset, 0)
            for dataset in DATASETS
        }

        if sum(dataset_counts.values()) != publication_row_count:
            raise RuntimeError(
                "gold:dataset_count_reconciliation_failed"
            )

        # ---------------------------------------------------------
        # Write execution report and export
        # ---------------------------------------------------------

        report = {
            "status": status,
            "gold_table": target,
            "gold_snapshot_id": int(snapshot),
            "gold_policy_hash": gold_policy,

            "silver_table": source,
            "silver_snapshot_id": int(source_snapshot),
            "silver_policy_hash": source_policy,

            "silver_observations_total": (
                total_silver_observations
            ),
            "gold_valid_observations": total_observations,

            "silver_current_products": (
                expected_current_products
            ),
            "gold_current_products": (
                int(gold_current_products)
            ),

            "excluded_invalid_observations": (
                excluded_invalid_observations
            ),
            "excluded_unverified_identity_observations": (
                excluded_unverified_identity_observations
            ),

            "publication_row_count": publication_row_count,
            "datasets": dataset_counts,

            "product_group_identity_status": "PROVISIONAL",

            "scope": (
                "Silver snapshot as-of; verified identities only; "
                "product groups are provisional; not live inventory; "
                "recommendation, embedding and webui outputs "
                "intentionally absent"
            ),
        }

        report_path = (
            output_root / "gold_execution_report.json"
        )

        report_path.write_text(
            json.dumps(
                report,
                indent=2,
                ensure_ascii=False,
            ),
            encoding="utf-8",
        )

        frame_dump = {
            "gold_snapshot_id": int(snapshot),
            "publication_row_count": publication_row_count,
            "dataset_counts": dataset_counts,
            "source_snapshot_id": int(source_snapshot),
            "observed_at_timezone": "UTC",
            "source_policy_hash": source_policy,
            "gold_policy_hash": gold_policy,
        }

        with (
            output_root / "gold_frames.json"
        ).open("w", encoding="utf-8") as handle:
            json.dump(
                frame_dump,
                handle,
                default=str,
                ensure_ascii=False,
                sort_keys=True,
            )

        _write_full_export(
            publication_rows,
            output_root / "ai_recommendation_export.json",
            target,
            snapshot,
            source_snapshot,
            source_policy,
            gold_policy,
        )

        print(
            json.dumps(
                report,
                ensure_ascii=False,
            ),
            flush=True,
        )

        return report

    finally:
        if observations is not None:
            observations.unpersist(blocking=False)

        spark.stop()
