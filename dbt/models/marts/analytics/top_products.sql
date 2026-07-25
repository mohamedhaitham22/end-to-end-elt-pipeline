with products as (

    select * from {{ ref('dim_products') }}

),

ranked as (

    select
        product_id,
        product_name,
        category,
        brand,
        unit_price,
        cost_price,
        total_units_sold,
        total_revenue,
        total_estimated_profit,
        rank() over (order by total_revenue desc) as revenue_rank,
        rank() over (order by total_units_sold desc) as units_sold_rank

    from products
    where total_units_sold > 0

)

select * from ranked
order by revenue_rank asc
