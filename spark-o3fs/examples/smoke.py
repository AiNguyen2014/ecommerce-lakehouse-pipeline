"""Synthetic Iceberg write/read/MERGE test, safe to run repeatedly."""
from uuid import uuid4

from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("ASUS-Iceberg-Smoke").getOrCreate()
table = "local.demo.smoke_" + uuid4().hex
try:
    assert spark.version == "3.5.7", spark.version
    assert spark.sparkContext.master == "spark://spark-master:7077"
    spark.sql("CREATE NAMESPACE IF NOT EXISTS local.demo")
    spark.sql(f"CREATE TABLE {table} (id BIGINT, name STRING) USING iceberg")
    spark.sql(f"INSERT INTO {table} VALUES (1, 'Spark'), (2, 'Iceberg')")
    merge = f"""
        MERGE INTO {table} t
        USING (SELECT 2L AS id, 'Iceberg OK' AS name
               UNION ALL SELECT 3L, 'WSL2') s
        ON t.id = s.id
        WHEN MATCHED THEN UPDATE SET name = s.name
        WHEN NOT MATCHED THEN INSERT (id, name) VALUES (s.id, s.name)
    """
    spark.sql(merge)
    spark.sql(merge)
    rows = [tuple(row) for row in spark.sql(f"SELECT * FROM {table} ORDER BY id").collect()]
    assert rows == [(1, "Spark"), (2, "Iceberg OK"), (3, "WSL2")], rows
    assert spark.sql(f"SELECT count(*) FROM {table}.snapshots").first()[0] >= 2
    spark.sql(f"SELECT * FROM {table} ORDER BY id").show()
    print(f"PASS: Spark standalone + Iceberg write/read/MERGE; table={table}")
finally:
    spark.stop()
