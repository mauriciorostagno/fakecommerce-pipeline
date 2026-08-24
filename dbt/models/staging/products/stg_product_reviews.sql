------------------------------------
-- stg_product_reviews.sql
-- Versión mínima (defensiva): si los reviews están rotos o generan errores
-- los dejamos como NULLs para evitar romper el pipeline de staging.
-- Si querés volver a extraer reviews, podemos usar el patrón replace(...''''...->>...)::jsonb
-- y jsonb_array_elements(reviews_json) AS r, pero en datasets sucios es más seguro
-- esta versión mínima hasta limpiar la data raw.
------------------------------------

select
    id::int as product_id,
    null::text as rating,
    null::text as comment,
    null::text as review_date,
    null::text as reviewer_name,
    null::text as reviewer_email
from {{ source('raw', 'products') }}
