"""Interactive ad-hoc SQL against the production Iceberg tables in Ozone O3FS.

Run FROM HOST (Windows PowerShell, repo root):
    docker exec -it asus-spark-iceberg-spark-master-o3fs-1 `
        /opt/spark/bin/spark-submit --master "spark://spark-master:7077" `
        --conf spark.ui.enabled=false `
        /lakehouse/silver-pilot/silver/query_prod_sql.py

Catalogs available in the session:
    silver.*  -> o3fs://lakehouse-silver.s3v/silver_v2_prod/warehouse
    gold.*    -> o3fs://lakehouse-silver.s3v/gold_v1_prod_20261118_r2/warehouse

Tables:
    silver.silver_v2_prod.publication_v2   # identity-history store (OBSERVATION/LEDGER/QUALITY)
    silver.silver_v2_prod.staging_v2
    gold.gold_v1_prod_20261118_r2.publication_v1   # Gold store: dataset_name + payload_json

Type a SQL query and press Enter. `.tables` lists tables, `.q <n>` previews
n rows of a table, `.quit` exits. Read-only: do NOT write to production.
"""
import re
from pyspark.sql import SparkSession

SILVER_ROOT = "o3fs://lakehouse-silver.s3v/silver_v2_prod/warehouse"
GOLD_ROOT = "o3fs://lakehouse-gold.s3v/gold_v1_prod_20261118_r2/warehouse"


def catalog_configs(catalog, warehouse_root):
    return [
        ("spark.sql.catalog.%s" % catalog, "org.apache.iceberg.spark.SparkCatalog"),
        ("spark.sql.catalog.%s.type" % catalog, "hadoop"),
        ("spark.sql.catalog.%s.warehouse" % catalog, warehouse_root),
        ("spark.hadoop.fs.o3fs.impl", "org.apache.hadoop.fs.ozone.OzoneFileSystem"),
        ("spark.hadoop.ozone.om.address", "om"),
        ("spark.hadoop.ozone.replication", "1"),
    ]


def build_spark():
    b = (SparkSession.builder.appName("prod-adhoc-sql")
         .config("spark.sql.extensions",
                 "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions"))
    for k, v in catalog_configs("silver", SILVER_ROOT) + catalog_configs("gold", GOLD_ROOT):
        b = b.config(k, v)
    spark = b.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark


def show_tables(spark):
    for catalog in ("silver", "gold"):
        print("--- %s ---" % catalog)
        for ns, tables in (("silver_v2_prod", ("publication_v2", "staging_v2")),
                           ("gold_v1_prod_20261118_r2", ("publication_v1",))):
            for t in tables:
                full = "%s.%s.%s" % (catalog, ns, t)
                try:
                    n = spark.sql("SELECT count(*) AS n FROM %s" % full).first()["n"]
                    print("  %-45s %s rows" % (full, n))
                except Exception as e:
                    print("  %-45s ERR %s" % (full, str(e)[:80]))


def main():
    spark = build_spark()
    print("Production read-only SQL.  .tables | .q <table> [n] | .quit")
    while True:
        try:
            line = input("sql> ").strip()
        except EOFError:
            break
        if not line:
            continue
        if line.lower() in (".quit", ".exit"):
            break
        if line == ".tables":
            show_tables(spark)
            continue
        qmatch = re.match(r"^\.q\s+(\S+)(?:\s+(\d+))?$", line, re.I)
        if qmatch:
            table = qmatch.group(1)
            n = int(qmatch.group(2) or 5)
            try:
                spark.table(table).show(n=n, truncate=60)
            except Exception as e:
                print("ERROR: %s" % e)
            continue
        try:
            spark.sql(line).show(n=20, truncate=60)
        except Exception as e:
            print("ERROR: %s" % e)
    spark.stop()


if __name__ == "__main__":
    main()
