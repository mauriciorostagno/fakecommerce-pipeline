{{ config(schema='marts', materialized='table') }}

with sales as (
    select
        customer_id,
        product_id,
        quantity,
        line_total
    from {{ ref('fact_sales') }}
),

revenue as (
    select
        customer_id,
        product_id,
        sum(quantity) as total_units,
        sum(line_total) as total_revenue
    from sales
    group by customer_id, product_id
)

select * from revenue
