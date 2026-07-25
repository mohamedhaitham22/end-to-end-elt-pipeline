with source as (

    select * from {{ source('raw', 'customers') }}

),

renamed as (

    select
        cast(customer_id as integer) as customer_id,
        trim(first_name) as first_name,
        trim(last_name) as last_name,
        lower(trim(email)) as email,
        trim(phone) as phone,
        trim(gender) as gender,
        cast(birth_date as date) as birth_date,
        trim(city) as city,
        trim(country) as country,
        cast(registration_date as date) as registration_date,
        trim(loyalty_level) as loyalty_level,
        coalesce(cast(is_active as boolean), true) as is_active

    from source

)

select * from renamed
