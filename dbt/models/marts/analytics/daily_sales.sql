with orders as (

    select * from {{ ref('fact_orders') }}

),

daily_metrics as (

    select
        cast(order_date as date) as date_day,
        count(distinct order_id) as total_orders,
        count(distinct case when order_status in ('Delivered', 'Shipped') then order_id end) as completed_orders,
        count(distinct case when order_status = 'Cancelled' then order_id end) as cancelled_orders,
        sum(gross_item_amount) as total_gross_revenue,
        sum(net_order_amount) as total_net_revenue,
        sum(discount_amount) as total_discounts_given,
        sum(shipping_cost) as total_shipping_revenue,
        avg(net_order_amount) as average_order_value

    from orders
    group by 1

)

select * from daily_metrics
order by date_day desc
