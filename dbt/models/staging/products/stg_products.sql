------------------------------------
-- stg_products.sql
-- Staging model for products coming from raw layer.
-- This model:
--   Selects only analytical columns
--   Casts numeric fields properly
--   Extracts fields from JSON (meta)
--   Prepares a clean and consistent table for the Data Warehouse
--
-- Defensive JSON handling: when arrays/objects come as "python-style" text
-- with single quotes, we first replace single quotes with double quotes,
-- coalesce empty strings, and then cast to jsonb before extracting.
------------------------------------

with raw as (
    select
        id::integer as id,
        title,
        description,
        category,
        brand,

        -- numeric fields cast properly (defensive: if coming as text)
        nullif(price::text, '')::numeric as price,
        nullif(discountpercentage::text, '')::numeric as discountpercentage,
        nullif(rating::text, '')::numeric as rating,
        nullif(stock::text, '')::integer as stock,

        -- Fix meta JSON (if meta is text with single quotes)
        replace(coalesce(nullif(meta::text, ''), '{}'), '''', '"')::jsonb as meta_json,

        -- If there are array fields (images, tags, reviews) you can create derived jsonb fields:
        replace(coalesce(nullif(images::text, ''), '[]'), '''', '"')::jsonb as images_json,
        replace(coalesce(nullif(tags::text, ''), '[]'), '''', '"')::jsonb as tags_json,
        replace(coalesce(nullif(reviews::text, ''), '[]'), '''', '"')::jsonb as reviews_json,

        -- keep original for reference if needed
        images,
        tags,
        reviews

    from {{ source('raw', 'products') }}
)

select
    id,
    title,
    description,
    category,
    brand,
    price,
    discountpercentage,
    rating,
    stock,
    (meta_json ->> 'createdAt')::timestamp as created_at,
    (meta_json ->> 'updatedAt')::timestamp as updated_at,
    images_json,
    tags_json,
    reviews_json
from raw
