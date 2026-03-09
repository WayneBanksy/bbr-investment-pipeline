# Daily Investment & Operations Dashboard — Data Pipeline

Production-ready data pipeline for a Daily Investment & Operations Dashboard at a private wealth management firm. Three independent data sources converge through a medallion architecture (Bronze → Silver → Gold) into two distinct outputs: a dashboard presentation layer and an analyst ad hoc dataset.

## Architecture

See [`docs/architecture_diagram.md`](docs/architecture_diagram.md) for Mermaid diagrams covering the full pipeline, Airflow DAG, execution timeline, and Azure infrastructure.

```
Sources           Python Loaders              Bronze              dbt Staging (Silver)         dbt Marts (Gold)              Outputs
─────────         ──────────────              ──────              ────────────────────         ────────────────              ───────
Portfolio    →  portfolio_loader.py        →  raw_positions    →  stg_positions           ─┐
  (CSV file)     schema drift, MV recon                          QUALIFY dedup              │
                                                                                            ├→  fct_daily_portfolio        → Dashboard
Market Data  →  market_data_client.py      →  raw_market_data →  stg_market_data            │    (incremental, today)
  (Vendor API)   retry, backoff, Pydantic                        VARIANT extraction         │
                                                                                            ├→  analytics_positions_detail → Analysts
Security     →  security_master_loader.py  →  raw_sec_master  →  stg_security_master   ─────┘    (view, all history)
  (Ops table)    CUSIP Luhn, SCD Type 2                          incremental MERGE
```

Quality gates at every boundary: Python loaders validate before load, dbt tests validate after transformation, and a custom AUM circuit breaker catches metric anomalies before data reaches the dashboard.

## Repository Structure

```
├── code/                                   Python ingestion layer
│   ├── market_data_client.py               API client — httpx, tenacity, retry/backoff, Pydantic validation
│   ├── portfolio_loader.py                 File ingestion — CSV, schema drift detection, MV reconciliation
│   └── security_master_loader.py           Change detection — SCD Type 2 prep, CUSIP Luhn check digit
│
├── dbt/                                    Transformation layer (Snowflake)
│   ├── dbt_project.yml                     Project config — materialization defaults by layer
│   ├── packages.yml                        dbt_utils dependency
│   ├── models/
│   │   ├── staging/                        Bronze → Silver (one model per source)
│   │   │   ├── _sources.yml                Source definitions + freshness SLA
│   │   │   ├── _stg_models.yml             Generic tests (unique, not_null, accepted_values)
│   │   │   ├── stg_positions.sql           Type casting, QUALIFY dedup, corrections override
│   │   │   ├── stg_market_data.sql         VARIANT JSON extraction (schema-on-read → schema-on-transform)
│   │   │   └── stg_security_master.sql     Incremental SCD Type 2 MERGE
│   │   └── marts/                          Gold → Presentation + Analytics
│   │       ├── _mart_models.yml            Mart tests + documentation
│   │       ├── fct_daily_portfolio.sql      Dashboard fact table — cross-source join, incremental
│   │       └── analytics_positions_detail.sql  Ad hoc analysis — wide view, all dates
│   └── tests/
│       └── assert_aum_day_over_day.sql     AUM variance circuit breaker (±10% threshold)
│
├── dags/
│   └── bbr_daily_pipeline.py               Airflow DAG — 3 parallel branches, quality gates, SLA monitoring
│
└── docs/
    ├── architecture_decisions.md           11 ADRs with alternatives and tradeoffs
    └── architecture_diagram.md             Mermaid diagrams: pipeline, DAG, timeline, infrastructure
```

## Design Decisions

This project includes [11 Architecture Decision Records](docs/architecture_decisions.md) documenting every significant design choice with alternatives considered and tradeoffs articulated:

| ADR | Decision |
|-----|----------|
| 001 | Medallion architecture (Bronze/Silver/Gold) with immutable bronze layer |
| 002 | Snowflake — TIME_TRAVEL, VARIANT columns, compute/storage separation |
| 003 | Airflow — SLA monitoring, retry policies, sensor patterns |
| 004 | dbt — testing framework, lineage, version-controlled transformations |
| 005 | Schema-on-read at ingestion, schema-on-transform at Silver layer |
| 006 | Parallel DAG branches — source failures isolated, no cascading delays |
| 007 | Python API client with retry, backoff, and staleness detection |
| 008 | SCD Type 2 for security master — point-in-time correctness |
| 009 | dbt model design — staging conventions, marts, and dual outputs |
| 010 | Bronze archival — Apache Iceberg on ADLS Gen2 with lifecycle tiering |
| 011 | Azure infrastructure — Astronomer Astro, Key Vault, Private Link |

## Key Patterns

**Consistent quality gates across all three loaders.** Each Python loader produces a `QualityReport` (or `ChangeReport`) with an `is_acceptable` property. The Airflow DAG gates downstream processing on this check — if quality fails, the pipeline halts before bad data reaches the warehouse.

**Financial-domain data validation** — not generic "check for nulls":
- CUSIP Luhn mod-10 check digit verification (catches manual transcription errors)
- Market value reconciliation (qty × price vs. reported MV, 1% tolerance)
- SCD Type 2 change rate circuit breaker (>20% of securities changed = suspect snapshot)
- AUM day-over-day variance threshold (±10%, calibrated against historical market volatility)
- Date ordering enforcement (trade ≤ settlement ≤ as_of)

**Idempotent at every layer** — reruns and backfills are safe by design:
- Python loaders: SHA-256 file hashing detects duplicate files, batch_id tracks lineage
- Bronze: Snowflake COPY INTO file metadata tracking prevents duplicate loads
- Silver: QUALIFY dedup ensures one row per grain, incremental MERGE for SCD
- Gold: MERGE on unique_key — corrections update in place, no duplicates

## Stack

| Layer | Technology |
|-------|------------|
| Orchestration | Apache Airflow (Astronomer Astro on Azure) |
| Warehouse | Snowflake on Azure |
| Transformation | dbt |
| Ingestion | Python — httpx, tenacity, Pydantic |
| Archival | Apache Iceberg on ADLS Gen2 |
| Secrets | Azure Key Vault |
| CI/CD | GitHub Actions |
