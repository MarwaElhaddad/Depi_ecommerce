-- =============================================================================
-- Model: dim_product
-- Grain: 1 row per product (product_key)
-- Purpose: Product catalog dimension with physical dimensions, category/brand
--          attributes, catalog selling price, and unit cost.
-- =============================================================================

select
    -- Primary & Natural Keys
    product_key,
    product_id,

    -- Product Classification & Branding
    product_category_name as category_name,
    product_name,
    product_brand,

    -- Physical Shipping Dimensions & Weight
    product_weight_g as weight_g,
    product_length_cm as length_cm,
    product_width_cm as width_cm,
    product_height_cm as height_cm,

    -- Catalog Pricing & Unit Cost
    price as catalog_price,
    cost as product_cost

from {{ source('stg', 'products') }}