with payments as (

    select * from {{ ref('stg_payments') }}

),

orders as (

    select * from {{ ref('stg_orders') }}

),

final as (

    select
        p.payment_id,
        p.order_id,
        o.customer_id,
        p.payment_date,
        p.payment_method,
        p.payment_status,
        p.transaction_id,
        p.amount,
        o.order_date,
        o.order_status

    from payments p
    left join orders o on p.order_id = o.order_id

)

select * from final
