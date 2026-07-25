with orders as (

    select * from {{ ref('fact_orders') }}

),

customers as (

    select * from {{ ref('dim_customers') }}

),

summary as (

    select
        count(distinct o.order_id) as total_orders,
        count(distinct o.customer_id) as total_ordering_customers,
        (select count(*) from customers) as total_registered_customers,
        sum(o.net_order_amount) as total_net_revenue,
        sum(o.gross_item_amount) as total_gross_item_revenue,
        sum(o.discount_amount) as total_discounts,
        sum(o.shipping_cost) as total_shipping_charges,
        avg(o.net_order_amount) as average_order_value,
        avg(o.total_line_items) as average_items_per_order

    from orders o

)

select * from summary
