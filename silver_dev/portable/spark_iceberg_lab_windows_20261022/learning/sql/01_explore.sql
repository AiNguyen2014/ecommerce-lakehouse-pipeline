SHOW CATALOGS;
SELECT input_file, count(*) AS observations
FROM bronze_preview GROUP BY input_file ORDER BY input_file;

SELECT source, source_category, product_name, price_text, crawler_at_text
FROM bronze_preview ORDER BY input_file, product_name LIMIT 10;

EXPLAIN FORMATTED SELECT input_file, count(*)
FROM bronze_preview GROUP BY input_file;
