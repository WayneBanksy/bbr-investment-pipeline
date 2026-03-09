{{
  config(
    materialized='table',
    tags=['market_data']
  )
}}

{#
  Bronze → Silver for market data quotes.

  Responsibilities:
    1. Extract typed fields from VARIANT JSON column (schema-on-read)
    2. Deduplicate on (symbol, as_of_date) — latest batch wins
    3. Filter to the current run date

  The Bronze table stores the raw API response as a single VARIANT column
  per quote. This model is where we impose schema — if the vendor adds
  a new field to the JSON, ingestion doesn't break. We choose when to
  promote new fields into the Silver layer.

  Connects to: market_data_client.py (upstream), fct_daily_portfolio (downstream)
#}

WITH source AS (

    SELECT
        raw_data:symbol::VARCHAR            AS symbol,
        raw_data:as_of_date::DATE           AS as_of_date,
        raw_data:close_price::DECIMAL(18,4) AS close_price,
        raw_data:volume::INTEGER            AS volume,
        raw_data:source::VARCHAR            AS source_system,
        _batch_id::VARCHAR                  AS batch_id,
        _loaded_at::TIMESTAMP_NTZ           AS _loaded_at
    FROM {{ source('bronze', 'raw_market_data') }}
    WHERE raw_data:as_of_date::DATE = '{{ var("run_date") }}'::DATE

)

SELECT
    {{ dbt_utils.generate_surrogate_key(['symbol', 'as_of_date']) }}
        AS quote_key,
    symbol,
    as_of_date,
    close_price,
    volume,
    source_system,
    batch_id,
    _loaded_at

FROM source
QUALIFY ROW_NUMBER() OVER (
    PARTITION BY symbol, as_of_date
    ORDER BY _loaded_at DESC
) = 1
