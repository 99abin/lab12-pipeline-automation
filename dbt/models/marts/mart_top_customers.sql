select
    c.customer_id,
    c.customer_name,
    c.region,
    count(*) as order_count,
    sum(f.quantity) as units_bought,
    sum(f.total_amount) as total_spending
from {{ ref('fact_sales') }} f
join {{ ref('dim_customer') }} c on f.customer_id = c.customer_id
group by c.customer_id, c.customer_name, c.region
order by total_spending desc, c.customer_id
