select
    order_date,
    country,
    count(*) as orders,
    sum(revenue) as revenue
from {{ ref('fct_orders') }}
group by 1, 2
