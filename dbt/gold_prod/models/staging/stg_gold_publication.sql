{{ config(materialized='view') }}

-- The Spark Gold publication is the atomic boundary. The JSON payload is
-- intentionally parsed in Gold Spark; dbt consumes typed marts published from
-- this table rather than reading Silver directly.
select
    dataset_name,
    row_key,
    policy_hash,
    source_snapshot_id,
    payload_hash,
    payload_json
from {{ source('gold', 'publication_v1') }}
where policy_hash is not null
