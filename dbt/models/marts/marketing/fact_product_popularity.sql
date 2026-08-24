{{ config(schema='marts', materialized='table') }}

with sales as (
    select
        product_id,
        quantity,
        line_total
    from {{ ref('fact_sales') }}
),

aggregated as (
    select
        product_id,
        sum(quantity) as total_units_sold,
        sum(line_total) as total_revenue_generated
    from sales
    group by product_id
)

select * from aggregated
