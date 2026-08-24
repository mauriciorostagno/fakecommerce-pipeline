-- dim_customers.sql
-- Dimension de clientes (nivel de complejidad ~7)
-- - Basada en stg_customers
-- - Normalizaciones leves y columna full_address para conveniencia
-- - Materialized as table

{{ config(schema='marts', materialized='table') }}

select
    id::integer as customer_id,
    first_name,
    last_name,
    email,
    phone,
    age::integer,
    gender,
    address_street,
    address_city,
    address_state,
    address_postal_code,
    address_country,
    -- full_address para reporting (concatena piezas no-nulas)
    trim(
      concat_ws(
        ', ',
        nullif(address_street, ''),
        nullif(address_city, ''),
        nullif(address_state, ''),
        nullif(address_postal_code, ''),
        nullif(address_country, '')
      )
    ) as full_address
from {{ ref('stg_customers') }}
