------------------------------------
-- stg_customers.sql
-- Staging model for customers coming from raw layer.
-- This model:
--   Selects only analytical columns
--   Casts numeric fields properly
--   Extracts address fields from JSON
--   Prepares a clean and standardized table
--
-- NOTE:
-- We defensivamente reparteamos las comillas simples a dobles en la
-- columna `address` (si viene como texto tipo Python), y usamos COALESCE
-- para evitar errores al castear.
------------------------------------

with source as (
    select
        id::integer as id,
        firstname as first_name,
        lastname as last_name,
        email,
        phone,
        age::integer as age,
        gender,

        -- address JSON map (defensivo: podríamos tener key 'street' o 'address')
        -- 1) normalizamos texto ('' -> ""), 2) casteamos a jsonb, 3) extraemos keys
        ( (replace(coalesce(nullif(address::text, ''), '{}'), '''', '"')::jsonb ->> 'street')
          ) as address_street_raw,
        ( (replace(coalesce(nullif(address::text, ''), '{}'), '''', '"')::jsonb ->> 'address')
          ) as address_street_alt,
        coalesce(
            (replace(coalesce(nullif(address::text, ''), '{}'), '''', '"')::jsonb ->> 'street'),
            (replace(coalesce(nullif(address::text, ''), '{}'), '''', '"')::jsonb ->> 'address')
        ) as address_street,

        (replace(coalesce(nullif(address::text, ''), '{}'), '''', '"')::jsonb ->> 'city')        as address_city,
        (replace(coalesce(nullif(address::text, ''), '{}'), '''', '"')::jsonb ->> 'state')       as address_state,
        (replace(coalesce(nullif(address::text, ''), '{}'), '''', '"')::jsonb ->> 'postalCode')  as address_postal_code,
        (replace(coalesce(nullif(address::text, ''), '{}'), '''', '"')::jsonb ->> 'country')     as address_country

    from {{ source('raw', 'customers') }}
)

select
    id,
    first_name,
    last_name,
    email,
    phone,
    age,
    gender,
    address_street,
    address_city,
    address_state,
    address_postal_code,
    address_country
from source
