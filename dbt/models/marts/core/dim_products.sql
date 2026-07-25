with products as (

    select * from {{ ref('stg_products') }}

),

order_items as (

    select * from {{ ref('stg_order_items') }}

),

product_performance as (

    select
        product_id,
        sum(quantity) as total_units_sold,
        sum(subtotal) as total_revenue

    from order_items
    group by 1

),

final as (

    select
        p.product_id,
        p.product_name,
        p.category,
        p.brand,
        p.supplier,
        p.unit_price,
        p.cost_price,
        (p.unit_price - p.cost_price) as unit_profit,
        case
            when p.unit_price > 0 then round((p.unit_price - p.cost_price) / p.unit_price, 4)
            else 0
        end as profit_margin_pct,
        p.stock_quantity,
        p.created_at,
        p.is_active,

        coalesce(pp.total_units_sold, 0) as total_units_sold,
        coalesce(pp.total_revenue, 0) as total_revenue,
        coalesce(pp.total_units_sold * (p.unit_price - p.cost_price), 0) as total_estimated_profit

    from products p
    left join product_performance pp on p.product_id = pp.product_id

)

select * from final
