with orders as (

    select * from {{ ref('stg_orders') }}

),

order_items as (

    select
        order_id,
        count(order_item_id) as total_line_items,
        sum(quantity) as total_quantity_ordered,
        sum(subtotal) as gross_item_amount

    from {{ ref('stg_order_items') }}
    group by 1

),

payments as (

    select
        order_id,
        sum(case when payment_status = 'Paid' then amount else 0 end) as total_paid_amount,
        max(payment_status) as primary_payment_status

    from {{ ref('stg_payments') }}
    group by 1

),

final as (

    select
        o.order_id,
        o.customer_id,
        o.order_date,
        o.shipping_date,
        o.order_status,
        o.shipping_address,
        o.city,
        o.country,
        o.shipping_cost,
        o.discount_amount,

        coalesce(oi.total_line_items, 0) as total_line_items,
        coalesce(oi.total_quantity_ordered, 0) as total_quantity_ordered,
        coalesce(oi.gross_item_amount, 0) as gross_item_amount,
        (coalesce(oi.gross_item_amount, 0) + o.shipping_cost - o.discount_amount) as net_order_amount,

        coalesce(p.total_paid_amount, 0) as total_paid_amount,
        coalesce(p.primary_payment_status, 'Unpaid') as payment_status

    from orders o
    left join order_items oi on o.order_id = oi.order_id
    left join payments p on o.order_id = p.order_id

)

select * from final
