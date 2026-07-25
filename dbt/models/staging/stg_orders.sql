with source as (

    select * from {{ source('raw', 'orders') }}

),

renamed as (

    select
        cast(order_id as integer) as order_id,
        cast(customer_id as integer) as customer_id,
        cast(order_date as timestamp) as order_date,
        cast(shipping_date as date) as shipping_date,
        trim(order_status) as order_status,
        trim(shipping_address) as shipping_address,
        trim(city) as city,
        trim(country) as country,
        cast(shipping_cost as numeric(10,2)) as shipping_cost,
        cast(discount_amount as numeric(10,2)) as discount_amount

    from source

)

select * from renamed
