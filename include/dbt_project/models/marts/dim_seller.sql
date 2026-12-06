-- =============================================================================
-- Model: dim_seller
-- Grain: 1 row per seller (seller_key)
-- Purpose: Seller dimension containing merchant company details, primary contact
--          attributes, and geospatial coordinates from stg.geolocation.
-- =============================================================================

select
    -- Primary & Natural Keys
    s.seller_key,
    s.seller_id,

    -- Merchant Company & Contact Details
    s.seller_company_name as company_name,
    s.seller_contact_name as contact_name,
    s.seller_contact_gender as contact_gender,
    s.seller_contact_age as contact_age,

    -- Geographic Location Attributes
    s.seller_zip_code_prefix as zip_code_prefix,
    s.seller_city as city,
    s.seller_state as state,

    -- Geospatial Coordinates (1:1 lookup from deduplicated stg.geolocation)
    g.geolocation_lat as lat,
    g.geolocation_lng as lng

from {{ source('stg', 'sellers') }} as s
left join {{ source('stg', 'geolocation') }} as g
    on s.seller_zip_code_prefix = g.zip_code_prefix