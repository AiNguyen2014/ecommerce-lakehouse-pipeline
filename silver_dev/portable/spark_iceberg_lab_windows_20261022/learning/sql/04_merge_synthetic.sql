-- Synthetic keys only; this does not choose an identity strategy for real products.
CREATE NAMESPACE IF NOT EXISTS silver_local.playground;
CREATE TABLE IF NOT EXISTS silver_local.playground.merge_demo (
  demo_id STRING,
  note STRING
) USING iceberg TBLPROPERTIES ('format-version'='2');

SELECT 'BEFORE_MERGE' AS phase, count(*) AS records
FROM silver_local.playground.merge_demo;

MERGE INTO silver_local.playground.merge_demo t
USING (SELECT 'synthetic_001' AS demo_id, 'first example' AS note
       UNION ALL SELECT 'synthetic_002', 'second example') s
ON t.demo_id = s.demo_id
WHEN NOT MATCHED THEN INSERT *;

SELECT 'AFTER_MERGE' AS phase, count(*) AS records
FROM silver_local.playground.merge_demo;
SELECT * FROM silver_local.playground.merge_demo ORDER BY demo_id;
