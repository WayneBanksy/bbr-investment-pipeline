{{
  config(
    materialized='table',
    tags=['positions']
  )
}}

{#
  Bronze → Silver for portfolio positions.

  Responsibilities:
    1. Type-cast raw columns to strict Snowflake types
    2. Deduplicate on (account_id, security_id, as_of_date) — corrections win
    3. Filter to the current run date (Airflow passes via --vars)

  Deduplication strategy:
    ORDER BY is_correction DESC, _loaded_at DESC so that:
      - Correction files always override originals (is_correction = TRUE sorts first)
      - If multiple corrections exist, the latest load wins
    QUALIFY avoids a CTE + filter — Snowflake-native, single-pass.

  Connects to: portfolio_loader.py (upstream), fct_daily_portfolio (downstream)
#}

WITH source AS (

    SELECT
        account_id::VARCHAR             AS account_id,
        security_id::VARCHAR            AS security_id,
        quantity::DECIMAL(18,6)         AS quantity,
        price::DECIMAL(18,4)            AS price,
        market_value::DECIMAL(18,2)     AS market_value,
        currency::VARCHAR(3)            AS currency,
        as_of_date::DATE                AS as_of_date,
        trade_date::DATE                AS trade_date,
        settlement_date::DATE           AS settlement_date,
        _is_correction::BOOLEAN         AS is_correction,
        _batch_id::VARCHAR              AS batch_id,
        _loaded_at::TIMESTAMP_NTZ       AS _loaded_at
    FROM {{ source('bronze', 'raw_positions') }}
    WHERE as_of_date::DATE = '{{ var("run_date") }}'::DATE

)

SELECT
    {{ dbt_utils.generate_surrogate_key(['account_id', 'security_id', 'as_of_date']) }}
        AS position_key,
    account_id,
    security_id,
    quantity,
    price,
    market_value,
    currency,
    as_of_date,
    trade_date,
    settlement_date,
    is_correction,
    batch_id,
    _loaded_at

FROM source
QUALIFY ROW_NUMBER() OVER (
    PARTITION BY account_id, security_id, as_of_date
    ORDER BY is_correction DESC, _loaded_at DESC
) = 1
