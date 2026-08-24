-- fact_sales.sql
-- Fact de ventas (nivel de complejidad ~7)
-- - Cada fila = una linea de carrito (cart x product)
-- - Basado en stg_carts (exploded) y enlazado a dimensiones
-- - Materialized as table

{{ config(schema='marts', materialized='table') }}

with carts as (
    select *
    from {{ ref('stg_carts') }}
)

select
    cart_id,
    customer_id,
    product_id,
    quantity,
    price as unit_price,
    total as line_total,
    discount_percentage,
    discounted_total as line_discounted_total,
    -- Métricas derivadas
    price * quantity as gross_revenue,
    discounted_total as net_revenue,
    product_title,
    product_thumbnail
from carts
