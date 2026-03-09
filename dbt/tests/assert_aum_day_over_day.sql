{#
  Custom data test: AUM day-over-day variance circuit breaker.

  Flags when total Assets Under Management changes by more than a
  configurable threshold (default 10%) between consecutive business days.
  Catches data pipeline failures that manifest as metric anomalies:
    - Truncated position files   → AUM drops sharply
    - Duplicate loads            → AUM doubles
    - Currency conversion errors → AUM spikes or collapses
    - Missing market data        → derived values drop to NULL

  Why 10%? Equity markets have moved ~7% intraday in extreme cases
  (March 2020). A diversified wealth portfolio moves less than the index.
  10% gives headroom for volatile days without false positives.

  dbt test contract: returns rows = failures. Zero rows = pass.
#}

WITH daily_aum AS (

    SELECT
        as_of_date,
        SUM(COALESCE(source_market_value, derived_market_value))  AS total_aum,
        COUNT(DISTINCT account_id)                                AS account_count
    FROM {{ ref('fct_daily_portfolio') }}
    GROUP BY as_of_date

),

with_prior AS (

    SELECT
        as_of_date,
        total_aum,
        account_count,
        LAG(total_aum)      OVER (ORDER BY as_of_date) AS prior_aum,
        LAG(as_of_date)     OVER (ORDER BY as_of_date) AS prior_date,
        LAG(account_count)  OVER (ORDER BY as_of_date) AS prior_account_count
    FROM daily_aum

)

-- Rows returned here are FAILURES — each row is an anomalous day
SELECT
    as_of_date,
    total_aum,
    prior_aum,
    prior_date,
    account_count,
    prior_account_count,
    ABS(total_aum - prior_aum) / NULLIF(prior_aum, 0) AS pct_change
FROM with_prior
WHERE
    prior_aum IS NOT NULL                                          -- skip first day (no comparison)
    AND ABS(total_aum - prior_aum) / NULLIF(prior_aum, 0)
        > {{ var('aum_change_threshold', 0.10) }}
