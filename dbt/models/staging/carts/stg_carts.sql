------------------------------------
-- stg_carts.sql (robusto frente a "Python-style" arrays)
-- This model:
--   Normalizes the cart structure
--   Splits the "products" text into product rows using regexp (no json parsing)
--   Extracts id/quantity/price/total with regex and casts safely
--   Links each cart entry to a customer
--
-- Reason: the raw.products field in carts is not valid JSON in many rows
-- (single quotes, embedded quotes, etc.). Trying to cast to json/jsonb
-- produced "invalid input syntax for type json" errors. This approach
-- is more tolerant for ad-hoc practice datasets.
------------------------------------

with exploded_items as (

    select
        c.id::int                                                as cart_id,
        (c.userid::int)                                          as customer_id,

        -- normalize each product chunk (we trim stray brackets/braces)
        regexp_replace(item_chunk, '^[\[\{\s]+|[\]\}\s]+$', '', 'g') as chunk

    from {{ source('raw', 'carts') }} c,
         lateral regexp_split_to_table(coalesce(products::text, ''), '\},\s*\{') as item_chunk

),

parsed as (

    select
        cart_id,
        customer_id,

        -- product id (integer)
        (regexp_match(chunk,
            $$['"]?id['"]?\s*[:=]\s*([0-9]+(?:\.[0-9]+)?)$$
        ))[1]::int                                    as product_id,

        -- quantity (integer)
        (regexp_match(chunk,
            $$['"]?quantity['"]?\s*[:=]\s*([0-9]+)$$
        ))[1]::int                                    as quantity,

        -- price (numeric, allow decimals)
        (regexp_match(chunk,
            $$['"]?price['"]?\s*[:=]\s*([0-9]+(?:\.[0-9]+)?)$$
        ))[1]::numeric                                as price,

        -- total (numeric)
        (regexp_match(chunk,
            $$['"]?total['"]?\s*[:=]\s*([0-9]+(?:\.[0-9]+)?)$$
        ))[1]::numeric                                as total,

        -- discountedTotal (numeric) — optional
        (regexp_match(chunk,
            $$['"]?discounted[Tt]otal['"]?\s*[:=]\s*([0-9]+(?:\.[0-9]+)?)$$
        ))[1]::numeric                                as discounted_total,

        -- discountPercentage (numeric) — optional
        (regexp_match(chunk,
            $$['"]?discount[Pp]ercentage['"]?\s*[:=]\s*([0-9]+(?:\.[0-9]+)?)$$
        ))[1]::numeric                                as discount_percentage,

        -- product title (best-effort; may fail if title contains same quotes unescaped)
        (regexp_match(chunk,
            $$['"]?title['"]?\s*[:=]\s*['"]([^'"]+)['"]$$
        ))[1]                                          as product_title,

        -- thumbnail (best-effort)
        (regexp_match(chunk,
            $$['"]?thumbnail['"]?\s*[:=]\s*['"]([^'"]+)['"]$$
        ))[1]                                          as product_thumbnail

    from exploded_items

)

select
    cart_id,
    customer_id,
    product_id,
    quantity,
    price,
    total,
    discount_percentage,
    discounted_total,
    product_title,
    product_thumbnail
from parsed
where product_id is not null   -- filter out junk chunks that didn't parse a product id
