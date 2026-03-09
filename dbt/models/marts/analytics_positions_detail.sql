{{
  config(
    materialized='view',
    schema='analytics',
    tags=['analytics', 'ad_hoc']
  )
}}

{#
  Ad hoc analysis dataset — the second output from the case study spec.

  Unlike fct_daily_portfolio (dashboard-optimized, incremental, today only),
  this view is designed for analyst exploration:
    - ALL historical dates, not filtered to today
    - ALL reference data fields (exchange, notional, country, CUSIP, ISIN)
    - Materialized as a VIEW so it's always current, no refresh needed
    - Lives in the `analytics` schema — analysts query directly via SQL

  Analysts use this for questions we can't predict:
    "What was our JPY fixed income exposure last quarter?"
    "Show me sector concentration trends over the past 6 months."
    "Which securities had CUSIP changes this year?"

  Connects to: same three stg_ models as fct_daily_portfolio
#}

WITH positions AS (

    SELECT *
    FROM {{ ref('stg_positions') }}

),

prices AS (

    SELECT *
    FROM {{ ref('stg_market_data') }}

),

securities AS (

    SELECT *
    FROM {{ ref('stg_security_master') }}

),

enriched AS (

    SELECT
        -- grain: one row per position per day
        p.position_key,
        p.account_id,
        p.security_id,
        p.as_of_date,

        -- position measures
        p.quantity,
        p.price                                     AS source_price,
        p.market_value                              AS source_market_value,
        p.currency                                  AS position_currency,
        p.trade_date,
        p.settlement_date,
        p.is_correction,

        -- market data
        pr.close_price                              AS market_close_price,
        pr.volume                                   AS market_volume,
        p.quantity * pr.close_price                  AS derived_market_value,

        -- reference data — ALL fields exposed for ad hoc slicing
        s.security_name,
        s.asset_class,
        s.sector,
        s.issuer,
        s.country,
        s.exchange,
        s.cusip,
        s.isin,
        s.notional,
        s.currency                                  AS security_currency,
        s.effective_from                            AS ref_effective_from,
        s.effective_to                              AS ref_effective_to,

        -- completeness flags
        pr.close_price IS NOT NULL                  AS has_market_price,
        s.security_id IS NOT NULL                   AS has_reference_data,

        -- audit
        p.batch_id,
        p._loaded_at

    FROM positions p

    LEFT JOIN prices pr
        ON  p.security_id = pr.symbol
        AND p.as_of_date  = pr.as_of_date

    LEFT JOIN securities s
        ON  p.security_id = s.security_id
        AND p.as_of_date  >= s.effective_from
        AND p.as_of_date  <= COALESCE(s.effective_to, '9999-12-31'::DATE)

)

SELECT * FROM enriched
