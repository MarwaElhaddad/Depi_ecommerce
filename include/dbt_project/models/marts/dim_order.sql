-- =============================================================================
-- Model: dim_order
-- Grain: 1 row per order (order_key)
-- Purpose: Enriches order headers with rolled-up payment and review metrics
--          so multi-payment or multi-review orders do not cause row fan-out.
-- =============================================================================

with payments_agg as (
    -- Aggregate all payment transactions per order
    select
        order_id,
        -- Comma-separated list of distinct payment methods used (e.g., 'boleto, credit_card')
        string_agg(distinct payment_type, ', ' order by payment_type) as payment_types,
        -- Total number of payment installments/transactions recorded for the order
        count(*) as payment_count,
        -- Highest installment plan count across the order's payments
        max(payment_installments) as max_installments,
        -- Total monetary amount paid across all payment records
        round(sum(payment_value), 2) as order_total_paid
    from {{ source('stg', 'order_payments') }}
    group by order_id
),

reviews_agg as (
    -- Aggregate customer reviews per order (keeping the most recent review text)
    select
        order_id,
        -- Average satisfaction score (1 to 5) if multiple reviews exist
        round(avg(review_score), 2) as avg_review_score,
        -- Title and message from the latest review based on review_creation_date
        arg_max(review_comment_title, review_creation_date) as review_title,
        arg_max(review_comment_message, review_creation_date) as review_message
    from {{ source('stg', 'order_reviews') }}
    group by order_id
)

select
    -- Primary & Natural Keys
    o.order_key,
    o.order_id,

    -- Order Lifecycle Status
    o.order_status,

    -- Payment Summary Attributes (default to 0 if an order has no payment rows)
    p.payment_types,
    coalesce(p.payment_count, 0) as payment_count,
    coalesce(p.max_installments, 0) as max_installments,
    coalesce(p.order_total_paid, 0.0) as order_total_paid,

    -- Customer Review Summary Attributes (NULL if the order was not reviewed)
    r.avg_review_score,
    r.review_title,
    r.review_message,

    -- Order Fulfillment & Delivery Timestamps
    o.order_purchase_timestamp as purchase_ts,
    o.order_approved_at as approved_ts,
    o.order_delivered_carrier_date as delivered_carrier,
    o.order_delivered_customer_date as delivered_cust,
    o.order_estimated_delivery_date as estimated_delivery

from {{ source('stg', 'orders') }} as o
left join payments_agg as p
    on o.order_id = p.order_id
left join reviews_agg as r
    on o.order_id = r.order_id