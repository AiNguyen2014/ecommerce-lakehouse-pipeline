from pyspark.sql import SparkSession

spark = (
    SparkSession.builder
    .appName("Silver-Iceberg-Smoke-Test")
    .getOrCreate()
)

catalog = "silver_local"
namespace = "silver_test"
table = "products_smoke"

try:
    # Create namespace
    spark.sql(
        f"CREATE NAMESPACE IF NOT EXISTS {catalog}.{namespace}"
    )

    # Create a test table
    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS
        {catalog}.{namespace}.{table} (
            item_id STRING,
            product_name STRING,
            price DECIMAL(20,4)
        )
        USING iceberg
    """)

    # Insert a synthetic product
    spark.sql(f"""
        INSERT INTO {catalog}.{namespace}.{table}
        VALUES (
            'TEST001',
            'Laptop Test',
            15000000.0000
        )
    """)

    # Read Iceberg table
    result = spark.sql(f"""
        SELECT *
        FROM {catalog}.{namespace}.{table}
    """)

    result.show(truncate=False)

    print("ICEBERG SMOKE TEST COMPLETED")

finally:
    spark.stop()