{{
  config(
    materialized='incremental',
    unique_key=['security_id', 'effective_from'],
    merge_update_columns=[
      'effective_to', 'is_current', 'change_type',
      'security_name', 'asset_class', 'sector', 'issuer',
      'currency', 'country', 'exchange', 'cusip', 'isin', 'notional',
      '_loaded_at'
    ],
    on_schema_change='fail',
    tags=['reference_data', 'scd']
  )
}}

{#
  Bronze → Silver for security master (SCD Type 2).

  Unlike the other staging models, this one is INCREMENTAL because it
  maintains a slowly changing dimension. Each run MERGEs new records
  from security_master_loader.py into the persistent SCD table.

  The Python loader does the hard work:
    - Change detection (ADDED, MODIFIED, DELETED, UNCHANGED)
    - CUSIP/ISIN validation
    - Quality gate (change rate circuit breaker, orphaned securities)
    - SCD record preparation (MODIFIED → close old + open new)

  This model receives the pre-classified records and MERGEs them:
    - ADDED:    INSERT new row (effective_from = today, is_current = TRUE)
    - MODIFIED: UPDATE existing row's effective_to, INSERT new version
    - DELETED:  UPDATE existing row's effective_to and is_current = FALSE

  The MERGE uses (security_id, effective_from) as the unique key.
  A MODIFIED security produces two Bronze records:
    1. Close record: matches existing (security_id, original effective_from) → UPDATE
    2. Open record:  new (security_id, today's effective_from) → INSERT

  Connects to: security_master_loader.py (upstream), fct_daily_portfolio (downstream)
#}

WITH source AS (

    SELECT
        security_id::VARCHAR            AS security_id,
        security_name::VARCHAR          AS security_name,
        asset_class::VARCHAR            AS asset_class,
        sector::VARCHAR                 AS sector,
        issuer::VARCHAR                 AS issuer,
        currency::VARCHAR(3)            AS currency,
        country::VARCHAR(2)             AS country,
        exchange::VARCHAR               AS exchange,
        cusip::VARCHAR(9)               AS cusip,
        isin::VARCHAR(12)               AS isin,
        notional::DECIMAL(18,2)         AS notional,
        effective_from::DATE            AS effective_from,
        effective_to::DATE              AS effective_to,
        is_current::BOOLEAN             AS is_current,
        change_type::VARCHAR            AS change_type,
        _batch_id::VARCHAR              AS batch_id,
        _loaded_at::TIMESTAMP_NTZ       AS _loaded_at
    FROM {{ source('bronze', 'raw_security_master') }}

    {% if is_incremental() %}
    WHERE _loaded_at > (SELECT MAX(_loaded_at) FROM {{ this }})
    {% endif %}

)

SELECT
    {{ dbt_utils.generate_surrogate_key(['security_id', 'effective_from']) }}
        AS security_version_key,
    security_id,
    security_name,
    asset_class,
    sector,
    issuer,
    currency,
    country,
    exchange,
    cusip,
    isin,
    notional,
    effective_from,
    effective_to,
    is_current,
    change_type,
    batch_id,
    _loaded_at

FROM source
