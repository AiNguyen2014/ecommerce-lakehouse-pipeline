select
  product_id, product_name, supplier, price,
  row_number() over (partition by product_name order by price) as price_rank
from {{ ref('stg_products') }}
