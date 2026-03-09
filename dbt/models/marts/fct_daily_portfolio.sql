{{
  config(
    materialized='incremental',
    unique_key='position_key',
    on_schema_change='fail',
    tags=['portfolio', 'dashboard']
  )
}}

{#
  Gold → Presentation layer: Daily portfolio fact table.

  Joins three Silver sources into a single dashboard-ready table:
    1. stg_positions     — spine (every position must appear)
    2. stg_market_data   — LEFT JOIN (prices may not have arrived yet)
    3. stg_security_master — LEFT JOIN with SCD date range (new securities
                             may not be in the master yet)

  Design decisions:
    - LEFT JOINs, not INNER: a client position must never vanish from a
      report because of a missing price or reference data gap. The dashboard
      shows "pending" rather than silently dropping the row.
    - SCD-aware join: positions.as_of_date matched to the security master
      version that was active on that date. Historical reports reflect the
      classification that was current at that time (ADR-008).
    - Incremental on position_key: corrections produce a new position_key
      value via the MERGE, replacing the stale row. Weekly --full-refresh
      eliminates accumulated drift.
    - Derived market value: quantity × close_price computed independently
      of the source market_value for reconciliation downstream.

  Connects to: all three stg_ models (upstream), dashboard (downstream)
#}

WITH positions AS (

    SELECT *
    FROM {{ ref('stg_positions') }}

    {% if is_incremental() %}
    WHERE _loaded_at > (SELECT MAX(_loaded_at) FROM {{ this }})
    {% endif %}

),

prices AS (

    SELECT
        symbol,
        as_of_date,
        close_price,
        volume
    FROM {{ ref('stg_market_data') }}

),

securities AS (

    SELECT
        security_id,
        security_name,
        asset_class,
        sector,
        issuer,
        country,
        cusip,
        isin,
        effective_from,
        effective_to,
        is_current
    FROM {{ ref('stg_security_master') }}

),

enriched AS (

    SELECT
        -- grain
        p.position_key,
        p.account_id,
        p.security_id,
        p.as_of_date,

        -- position measures
        p.quantity,
        p.price                                     AS source_price,
        p.market_value                              AS source_market_value,
        p.currency,
        p.trade_date,
        p.settlement_date,

        -- market data enrichment
        pr.close_price                              AS market_close_price,
        pr.volume                                   AS market_volume,
        p.quantity * pr.close_price                  AS derived_market_value,

        -- reference data enrichment (SCD-aware)
        s.security_name,
        s.asset_class,
        s.sector,
        s.issuer,
        s.country,
        s.cusip,
        s.isin,

        -- data completeness flags (dashboard shows these as status indicators)
        pr.close_price IS NOT NULL                  AS has_market_price,
        s.security_id IS NOT NULL                   AS has_reference_data,
        p.is_correction,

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

SELECT
    *,
    CURRENT_TIMESTAMP()     AS refreshed_at
FROM enriched
