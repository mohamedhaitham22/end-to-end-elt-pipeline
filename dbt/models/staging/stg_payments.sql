with source as (

    select * from {{ source('raw', 'payments') }}

),

renamed as (

    select
        cast(payment_id as integer) as payment_id,
        cast(order_id as integer) as order_id,
        cast(payment_date as timestamp) as payment_date,
        trim(payment_method) as payment_method,
        trim(payment_status) as payment_status,
        trim(transaction_id) as transaction_id,
        cast(amount as numeric(10,2)) as amount

    from source

)

select * from renamed
