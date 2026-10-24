CREATE NAMESPACE IF NOT EXISTS silver_local.learning_check;
CREATE TABLE IF NOT EXISTS silver_local.learning_check.synthetic (
  demo_id STRING, note STRING
) USING iceberg TBLPROPERTIES ('format-version'='2');
MERGE INTO silver_local.learning_check.synthetic t
USING (SELECT 'test_001' AS demo_id, 'synthetic only' AS note
       UNION ALL SELECT 'test_002', 'synthetic only') s
ON t.demo_id=s.demo_id WHEN NOT MATCHED THEN INSERT *;
MERGE INTO silver_local.learning_check.synthetic t
USING (SELECT 'test_001' AS demo_id, 'synthetic only' AS note
       UNION ALL SELECT 'test_002', 'synthetic only') s
ON t.demo_id=s.demo_id WHEN NOT MATCHED THEN INSERT *;
SELECT 'CHECK_SYNTHETIC_COUNT', count(*) FROM silver_local.learning_check.synthetic;
SELECT 'CHECK_BRONZE_COUNT', count(*) FROM bronze_preview;
