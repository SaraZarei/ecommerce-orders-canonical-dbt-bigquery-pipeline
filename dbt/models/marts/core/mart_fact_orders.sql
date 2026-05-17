{{
    config(
        materialized = 'table',
        partition_by = {
            'field': 'order_date',
            'data_type': 'date'
        },
        cluster_by = ['source_system', 'global_customer_id']
    )
}}

{#
  mart_fact_orders
  ─────────────────
  Order-level analytics fact table. One row per order.
  Adds the revenue eligibility rule + revenue_amount metric so every
  downstream KPI mart uses an identical, consistent revenue definition.

  Revenue eligibility:
    • not a test order
    • not cancelled
    • not refunded / returned
    • order_total_num is not null
    • order_total_num >= 0
#}

select
    -- ── KEYS ─────────────────────────────────────────────────────────────────
    global_order_id,
    source_system,
    order_id,
    global_customer_id,
    customer_id,
    email,

    -- ── DATES ─────────────────────────────────────────────────────────────────
    order_date,
    order_created_at,
    order_processed_at,
    order_updated_at,
    order_event_ts,
    order_event_date,
    ingest_date,
    report_date,

    -- ── STATUSES ──────────────────────────────────────────────────────────────
    order_status,
    financial_status,
    fulfillment_status,
    order_status_canon,
    payment_status,
    fulfillment_status_canon,

    -- ── GEO / CURRENCY ────────────────────────────────────────────────────────
    currency,
    currency_canon,
    shipping_country,
    shipping_country_canon,
    fulfillment_channel,

    -- ── MONEY (raw + standardised NUMERIC) ────────────────────────────────────
    order_total,
    subtotal_price,
    total_discounts,
    total_tax,
    order_total_num,
    subtotal_price_num,
    total_discounts_num,
    total_tax_num,

    -- ── FLAGS ─────────────────────────────────────────────────────────────────
    is_test,
    tags,
    is_test_order,
    is_cancelled,
    is_refund_or_return,
    dq_global_order_id_is_null,
    dq_order_id_is_null,
    dq_order_created_at_is_null,
    dq_order_total_is_null,
    dq_order_total_is_negative,
    dq_currency_invalid_format,
    dq_shipping_country_invalid_format,
    dq_has_issue,

    -- ── REVENUE RULE ──────────────────────────────────────────────────────────
    -- An order counts as revenue-eligible when it is not a test, not cancelled,
    -- not refunded/returned, and has a valid non-negative total.
    (
        coalesce(is_test_order,        false) = false
        and coalesce(is_cancelled,     false) = false
        and coalesce(is_refund_or_return, false) = false
        and order_total_num is not null
        and order_total_num >= 0
    )                                                  as is_revenue_eligible,

    case
        when
            coalesce(is_test_order,        false) = false
            and coalesce(is_cancelled,     false) = false
            and coalesce(is_refund_or_return, false) = false
            and order_total_num is not null
            and order_total_num >= 0
        then order_total_num
        else cast(0 as numeric)
    end                                                as revenue_amount

from {{ ref('int_orders_canonical') }}
