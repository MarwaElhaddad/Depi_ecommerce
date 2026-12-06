-- =============================================================================
-- Model: dim_date
-- Grain: 1 row per calendar day (date_key in YYYYMMDD integer format)
-- Purpose: Dynamic calendar dimension spanning the earliest to latest dates
--          across both order purchases and item shipping limits.
-- =============================================================================

with bounds as (
    -- Find the minimum and maximum dates across both fact date foreign keys
    -- so every purchase_date_key and shipping_date_key matches a valid dim_date row
    select
        least(
            (select min(cast(order_purchase_timestamp as date)) from {{ source('stg', 'orders') }}),
            (select min(cast(shipping_limit_date as date)) from {{ source('stg', 'order_items') }})
        ) as min_date,
        greatest(
            (select max(cast(order_purchase_timestamp as date)) from {{ source('stg', 'orders') }}),
            (select max(cast(shipping_limit_date as date)) from {{ source('stg', 'order_items') }})
        ) as max_date
),

date_spine as (
    -- Generate one continuous row per calendar day from min_date through max_date
    select
        unnest(generate_series(min_date, max_date, interval 1 day))::date as full_date
    from bounds
)

select
    -- Integer surrogate primary key in YYYYMMDD format (e.g., 20250605)
    cast(strftime(full_date, '%Y%m%d') as integer) as date_key,

    -- Standard ISO calendar date (YYYY-MM-DD)
    full_date,

    -- Calendar hierarchy attributes for BI slicing & rollups
    extract(day from full_date)::integer as day,
    extract(month from full_date)::integer as month,
    strftime(full_date, '%B') as month_name,
    extract(quarter from full_date)::integer as quarter,
    extract(year from full_date)::integer as year,

    -- Day-of-week & weekend flags (DuckDB dayofweek: 0 = Sunday, 6 = Saturday)
    strftime(full_date, '%A') as day_of_week,
    dayofweek(full_date) in (0, 6) as is_weekend

from date_spine
order by date_key