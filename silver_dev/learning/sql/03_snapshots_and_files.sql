SELECT committed_at, snapshot_id, operation,
       summary['total-records'] AS total_records
FROM silver_local.playground.bronze_copy.snapshots
ORDER BY committed_at;

SELECT content, file_format, record_count, file_path
FROM silver_local.playground.bronze_copy.files;

DESCRIBE TABLE EXTENDED silver_local.playground.bronze_copy;
