with customers as (

    select * from {{ ref('dim_customers') }}

),

segmented as (

    select
        customer_id,
        full_name,
        email,
        loyalty_level,
        country,
        registration_date,
        total_orders,
        total_lifetime_value,
        first_order_date,
        most_recent_order_date,
        case
            when total_lifetime_value >= 1000 then 'High Value (1000+)'
            when total_lifetime_value >= 500 then 'Medium Value (500-999)'
            when total_lifetime_value > 0 then 'Low Value (1-499)'
            else 'No Purchase'
        end as ltv_tier

    from customers

)

select * from segmented
