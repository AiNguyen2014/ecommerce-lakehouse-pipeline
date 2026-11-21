{{ config(materialized='table', file_format='iceberg') }}

with products as (
    select
        row_key as product_key,
        get_json_object(payload_json, '$.product_name') as product_name,
        get_json_object(payload_json, '$.brand') as brand,
        get_json_object(payload_json, '$.description') as description,
        get_json_object(payload_json, '$.image_url') as image_url,
        get_json_object(payload_json, '$.product_url') as product_url,
        get_json_object(payload_json, '$.category_key') as category_key,
        get_json_object(payload_json, '$.product_group_key') as product_group_key,
        cast(get_json_object(payload_json, '$.is_current') as boolean) as is_current,
        source_snapshot_id,
        policy_hash
    from {{ ref('stg_gold_publication') }}
    where dataset_name = 'dim_product'
)
select * from products
where is_current = true
