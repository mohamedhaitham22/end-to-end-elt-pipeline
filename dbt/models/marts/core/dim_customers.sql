with customers as (

    select * from {{ ref('stg_customers') }}

),

orders as (

    select * from {{ ref('stg_orders') }}

),

order_items as (

    select * from {{ ref('stg_order_items') }}

),

customer_orders as (

    select
        customer_id,
        min(order_date) as first_order_date,
        max(order_date) as most_recent_order_date,
        count(distinct order_id) as total_orders,
        sum(shipping_cost) as total_shipping_cost,
        sum(discount_amount) as total_discounts

    from orders
    group by 1

),

customer_spend as (

    select
        o.customer_id,
        sum(oi.subtotal) as total_item_spend

    from orders o
    join order_items oi on o.order_id = oi.order_id
    group by 1

),

final as (

    select
        c.customer_id,
        c.first_name,
        c.last_name,
        c.first_name || ' ' || c.last_name as full_name,
        c.email,
        c.phone,
        c.gender,
        c.birth_date,
        c.city,
        c.country,
        c.registration_date,
        c.loyalty_level,
        c.is_active,

        coalesce(co.total_orders, 0) as total_orders,
        coalesce(cs.total_item_spend, 0) as total_item_spend,
        coalesce(co.total_shipping_cost, 0) as total_shipping_cost,
        coalesce(co.total_discounts, 0) as total_discounts,
        coalesce(cs.total_item_spend, 0) + coalesce(co.total_shipping_cost, 0) - coalesce(co.total_discounts, 0) as total_lifetime_value,
        co.first_order_date,
        co.most_recent_order_date

    from customers c
    left join customer_orders co on c.customer_id = co.customer_id
    left join customer_spend cs on c.customer_id = cs.customer_id

)

select * from final
