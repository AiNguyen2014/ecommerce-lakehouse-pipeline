-- Read-only source preview; no Silver business transformations.
CREATE OR REPLACE TEMP VIEW bronze_text
USING text
OPTIONS (path '/bronze/*/products_laptop.json');

CREATE OR REPLACE TEMP VIEW bronze_preview AS
SELECT input_file_name() AS input_file,
       value AS raw_json,
       get_json_object(value, '$.source') AS source,
       get_json_object(value, '$.category') AS source_category,
       get_json_object(value, '$.product_name') AS product_name,
       get_json_object(value, '$.price') AS price_text,
       get_json_object(value, '$.crawler_at') AS crawler_at_text
FROM bronze_text;

SELECT 'BRONZE_INPUT_ROWS' AS check_name, count(*) AS observations FROM bronze_preview;
