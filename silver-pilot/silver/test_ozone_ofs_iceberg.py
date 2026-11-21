from pyspark.sql import SparkSession
from pyspark.sql.functions import lit
import sys

RUN_ID = sys.argv[1]
WAREHOUSE = (
    f"o3fs://lakehouse-silver.s3v/"
    f"silver_v2_ofs_iceberg_probe_{RUN_ID}/warehouse"
)

spark = (
    SparkSession.builder
    .appName(f"Silver-OFS-Iceberg-Probe-{RUN_ID}")
    .config("spark.sql.extensions",
            "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
    .config("spark.sql.catalog.ofs_probe",
            "org.apache.iceberg.spark.SparkCatalog")
    .config("spark.sql.catalog.ofs_probe.type", "hadoop")
    .config("spark.sql.catalog.ofs_probe.warehouse", WAREHOUSE)
    .config("spark.hadoop.fs.o3fs.impl",
            "org.apache.hadoop.fs.ozone.OzoneFileSystem")
    .config("spark.hadoop.ozone.om.address", "om")
    .config("spark.hadoop.ozone.replication", "1")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

try:
    print("=== STEP 1: CHECK OFS FILESYSTEM ===")

    jvm = spark.sparkContext._jvm
    conf = spark.sparkContext._jsc.hadoopConfiguration()
    uri = jvm.java.net.URI("o3fs://lakehouse-silver.s3v")
    fs = jvm.org.apache.hadoop.fs.FileSystem.get(uri, conf)

    print("Filesystem class:", fs.getClass().getName())

    probe_path = jvm.org.apache.hadoop.fs.Path(
        WAREHOUSE + "/filesystem_probe.txt"
    )

    print("=== STEP 2: WRITE AND READ OFS FILE ===")

    stream = fs.create(probe_path, True)
    stream.writeUTF("OFS_WRITE_READ_OK")
    stream.close()

    print("File exists:", fs.exists(probe_path))

    stream = fs.open(probe_path)
    value = stream.readUTF()
    stream.close()

    print("Read back:", value)

    if value != "OFS_WRITE_READ_OK":
        raise RuntimeError("OFS_READ_BACK_MISMATCH")

    print("=== STEP 3: CREATE ICEBERG TABLE ===")

    spark.sql("""
        CREATE NAMESPACE IF NOT EXISTS ofs_probe.silver_probe
    """)

    table = "ofs_probe.silver_probe.write_probe"

    df = spark.createDataFrame(
        [
            (1, "Laptop", RUN_ID),
            (2, "Monitor", RUN_ID)
        ],
        ["id", "product_name", "batch_id"]
    )

    (
        df.writeTo(table)
        .using("iceberg")
        .tableProperty("format-version", "2")
        .create()
    )

    print("=== STEP 4: READ ICEBERG TABLE ===")

    result = spark.table(table)
    result.show(truncate=False)

    count = result.count()
    print("ICEBERG_ROW_COUNT:", count)

    if count != 2:
        raise RuntimeError("ICEBERG_ROW_COUNT_MISMATCH")

    print("=== STEP 5: VERIFY SNAPSHOT ===")

    snapshots = spark.sql(
        f"SELECT snapshot_id, operation "
        f"FROM {table}.snapshots"
    )

    snapshots.show(truncate=False)

    if snapshots.count() < 1:
        raise RuntimeError("ICEBERG_SNAPSHOT_NOT_FOUND")

    print("OFS_ICEBERG_TEST_SUCCESS")

finally:
    spark.stop()
