------------------------------------
-- stg_product_dimensions.sql
-- Extract width/height/depth from dimensions JSON stored as text
-- Defensive approach: fix single quotes and empty values before parsing
------------------------------------

with raw as (
    select
        id
        , dimensions
    from {{ source('raw', 'products') }}
),

parsed as (
    select
        id::int as product_id,

        -- Replace single quotes -> double quotes, default to '{}' when empty,
        -- then extract numeric fields safely using nullif and cast.
        nullif(
            (replace(coalesce(nullif(dimensions::text, ''), '{}'), '''', '"')::jsonb ->> 'width'),
            ''
        )::double precision as width,

        nullif(
            (replace(coalesce(nullif(dimensions::text, ''), '{}'), '''', '"')::jsonb ->> 'height'),
            ''
        )::double precision as height,

        nullif(
            (replace(coalesce(nullif(dimensions::text, ''), '{}'), '''', '"')::jsonb ->> 'depth'),
            ''
        )::double precision as depth

    from raw
)

select * from parsed
