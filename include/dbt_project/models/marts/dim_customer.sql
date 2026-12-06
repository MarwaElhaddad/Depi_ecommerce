-- =============================================================================
-- Model: dim_customer
-- Grain: 1 row per customer (customer_key)
-- Purpose: Customer dimension enriched with latitude and longitude coordinates
--          from stg.geolocation via zip_code_prefix.
-- =============================================================================

select
    -- Primary & Natural Keys
    c.customer_key,
    c.customer_id,
    c.customer_unique_id,

    -- Customer Demographics & Segmentation
    c.customer_name,
    c.customer_gender,
    c.customer_age,
    c.customer_segment,

    -- Geographic Location Attributes
    c.customer_zip_code_prefix as zip_code_prefix,
    c.customer_city as city,
    c.customer_state as state,

    -- Geospatial Coordinates (1:1 lookup from deduplicated stg.geolocation)
    g.geolocation_lat as lat,
    g.geolocation_lng as lng

from {{ source('stg', 'customers') }} as c
left join {{ source('stg', 'geolocation') }} as g
    on c.customer_zip_code_prefix = g.zip_code_prefix