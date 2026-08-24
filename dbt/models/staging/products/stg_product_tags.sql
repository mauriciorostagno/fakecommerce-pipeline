-- ============================================================
-- stg_product_tags
-- Description:
--      Extract tags from raw.products (array stored as text)
--      and normalize them into a 1 row per tag per product table.
-- ============================================================

with source as (

    select
        id::integer as product_id,
        tags
    from {{ source('raw', 'products') }}

),

clean as (

    select
        product_id,
        trim(replace(tag, '''', '')) as tag
    from source,
    lateral unnest(
        regexp_split_to_array(
            replace(replace(tags, '[', ''), ']', ''),
            ','
        )
    ) AS tag

)

select * from clean
