-- Teaching table only: raw JSON text and input path, NOT a proposed Silver schema.
CREATE NAMESPACE IF NOT EXISTS silver_local.playground;
CREATE TABLE IF NOT EXISTS silver_local.playground.bronze_copy (
  input_file STRING,
  raw_json STRING
) USING iceberg TBLPROPERTIES ('format-version'='2');

SELECT 'BEFORE_APPEND' AS phase, count(*) AS observations
FROM silver_local.playground.bronze_copy;

INSERT INTO silver_local.playground.bronze_copy
SELECT input_file, raw_json FROM bronze_preview;

SELECT 'AFTER_APPEND' AS phase, count(*) AS observations
FROM silver_local.playground.bronze_copy;
