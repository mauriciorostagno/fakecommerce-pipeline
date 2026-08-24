-- dim_products.sql
-- Dimension de productos (nivel de complejidad ~7)
-- - Basada 100% en staging (stg_products + stg_product_dimensions + stg_product_tags + stg_product_reviews)
-- - Materialized as table

{{ config(schema='marts', materialized='table') }}

with
p as (
    select
        id::integer                                  as product_id,
        title,
        description,
        category,
        brand,
        price::numeric,
        discountpercentage::numeric                  as discount_percentage,
        rating::numeric                               as rating,
        stock::integer,
        created_at,
        updated_at
    from {{ ref('stg_products') }}
),

dims as (
    select
        product_id::integer,
        width::double precision,
        height::double precision,
        depth::double precision
    from {{ ref('stg_product_dimensions') }}
),

tags as (
    select
        product_id::integer,
        string_agg(tag, ',') as tags
    from {{ ref('stg_product_tags') }}
    group by product_id
),

reviews_agg as (
    select
        product_id::integer,
        -- calculos seguros: promedio numérico y conteo
        avg(nullif(regexp_replace(rating::text, '[^0-9\.]', '', 'g') , '')::numeric) as avg_rating,
        count(*) as reviews_count
    from {{ ref('stg_product_reviews') }}
    where rating is not null and rating <> ''
    group by product_id
)

select
    p.product_id,
    p.title,
    p.description,
    p.category,
    p.brand,
    p.price,
    p.discount_percentage,
    coalesce(reviews_agg.avg_rating, p.rating) as avg_rating,
    coalesce(reviews_agg.reviews_count, 0)      as reviews_count,
    p.stock,
    dims.width,
    dims.height,
    dims.depth,
    tags.tags,
    p.created_at,
    p.updated_at
from p
left join dims using (product_id)
left join tags using (product_id)
left join reviews_agg using (product_id)
