select
    order_id,
    order_date,
    customer_id,
    coalesce(country, 'unknown') as country,
    sum(quantity) as items,
    sum(quantity * unit_price) as revenue
from {{ source('staging', 'order_lines') }}
group by 1, 2, 3, 4
