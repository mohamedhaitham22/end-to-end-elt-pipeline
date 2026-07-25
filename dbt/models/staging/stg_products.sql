with source as (

    select * from {{ source('raw', 'products') }}

),

renamed as (

    select
        cast(product_id as integer) as product_id,
        trim(product_name) as product_name,
        trim(category) as category,
        trim(brand) as brand,
        trim(supplier) as supplier,
        cast(unit_price as numeric(10,2)) as unit_price,
        cast(cost_price as numeric(10,2)) as cost_price,
        cast(stock_quantity as integer) as stock_quantity,
        cast(created_at as timestamp) as created_at,
        coalesce(cast(is_active as boolean), true) as is_active

    from source

)

select * from renamed
