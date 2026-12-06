-- =============================================================================
-- Model: fact_order
-- Grain: 1 row per order line item (order_item_key)
-- Purpose: Central fact table linking line-item revenue, freight, discount,
--          and product cost metrics to all 5 Star Schema dimensions.
-- =============================================================================

select
    -- Primary Key (line-item grain)
    oi.order_item_key,

    -- Dimension Foreign Keys (Surrogate Keys)
    o.order_key,
    c.customer_key,
    p.product_key,
    s.seller_key,

    -- Role-Playing Date Foreign Keys (YYYYMMDD integer format matching dim_date.date_key)
    cast(strftime(cast(o.order_purchase_timestamp as date), '%Y%m%d') as integer) as purchase_date_key,
    cast(strftime(cast(oi.shipping_limit_date as date), '%Y%m%d') as integer) as shipping_date_key,

    -- Degenerate Dimensions (natural identifiers kept on the fact for fast lookup)
    oi.order_id,
    oi.order_item_id as order_item_seq,

    -- Line-Item Financial Measures (cast to DECIMAL(10,2) for exact accounting)
    cast(oi.price as decimal(10, 2)) as item_price,
    cast(oi.freight_value as decimal(10, 2)) as freight_value,
    cast(coalesce(oi.discount_rate, 0.0) as decimal(10, 4)) as discount_rate,
    cast(p.cost as decimal(10, 2)) as product_cost,

    -- Net Line-Item Profit Margin = Net Selling Price (after discount) - Product Cost
    cast(
        (oi.price * (1.0 - coalesce(oi.discount_rate, 0.0))) - p.cost
        as decimal(10, 2)
    ) as profit_margin

from {{ source('stg', 'order_items') }} as oi

-- Join stg.orders to retrieve order_key, customer_id, and purchase_date_key
inner join {{ source('stg', 'orders') }} as o
    on oi.order_id = o.order_id

-- Join stg.customers to map natural customer_id -> surrogate customer_key
inner join {{ source('stg', 'customers') }} as c
    on o.customer_id = c.customer_id

-- Join stg.products to map natural product_id -> surrogate product_key and unit cost
inner join {{ source('stg', 'products') }} as p
    on oi.product_id = p.product_id

-- Join stg.sellers to map natural seller_id -> surrogate seller_key
inner join {{ source('stg', 'sellers') }} as s
    on oi.seller_id = s.seller_id