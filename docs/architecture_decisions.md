# Architecture Decision Records — BBR Pipeline Case Study

## ADR-001: Medallion Architecture (Bronze/Silver/Gold)

**Decision:** Use a three-layer medallion architecture with an immutable bronze layer.

**Context:** BBR requires auditability ("what changed, when, and why"), late-arriving corrections, and reprocessability. A single-layer approach would require overwriting data, losing the audit trail.

**Alternatives Considered:**
- **Single staging → production:** Simpler, fewer tables, but no audit trail, corrections overwrite history, no reprocessability
- **Lambda architecture (batch + real-time):** Over-engineered for a daily batch pipeline with an 8am deadline
- **ELT with views only (no materialization):** Lower storage but query performance suffers for dashboard workloads, harder to debug

**Tradeoff:** More storage and more transformation stages to manage. Acceptable because Snowflake storage is cheap and the auditability/reprocessing benefits are critical for a wealth management firm.

**When to revisit:** If data volumes grow to 100M+ rows daily, consider whether gold layer should be materialized tables vs. incremental models.

---

## ADR-002: Snowflake as Data Warehouse

**Decision:** Use Snowflake for all pipeline stages (staging, warehouse, presentation layer).

**Context:** Wayne has deep Snowflake expertise. BBR is a wealth management firm — Snowflake is widely adopted in financial services. Key features: TIME_TRAVEL for auditability, VARIANT columns for schema-on-read, STREAMS for change data capture, separation of compute/storage for cost optimization.

**Alternatives Considered:**
- **BigQuery:** Strong serverless model but less adoption in traditional finance, Wayne has less experience
- **Databricks/Delta Lake:** Better for ML workloads, but this is a BI/reporting pipeline — overkill
- **PostgreSQL:** Lower cost but no native time travel, scaling limitations, no variant type flexibility

**Tradeoff:** Vendor lock-in, compute costs for always-on warehouses. Mitigated by using warehouse auto-suspend, right-sizing compute per workload, and keeping transformation logic in dbt (portable SQL).

---

## ADR-003: Airflow for Orchestration

**Decision:** Use Apache Airflow for pipeline orchestration.

**Context:** Need SLA monitoring (8am deadline), retry policies, dependency management across three independent data sources, sensor patterns for file arrival detection, and integration with Snowflake + dbt.

**Alternatives Considered:**
- **dbt Cloud scheduler:** Simpler but limited to dbt jobs only — can't orchestrate Python ingestion, API calls, or file sensors
- **Prefect/Dagster:** Modern alternatives with better developer UX, but less mature in financial services, smaller talent pool
- **Snowflake Tasks + Streams:** Native to Snowflake but limited orchestration logic, no sensor patterns, harder to debug

**Tradeoff:** Operational overhead of running/maintaining Airflow. Mitigated by using managed Airflow (MWAA, Astronomer, or Cloud Composer) instead of self-hosted.

---

## ADR-004: dbt for Transformation Layer

**Decision:** Use dbt for all SQL transformations in silver, gold, and presentation layers.

**Context:** dbt provides built-in testing framework (uniqueness, not_null, referential integrity, custom tests), auto-generated documentation, column-level lineage, version-controlled transformations, and modular SQL with ref() dependencies.

**Alternatives Considered:**
- **Stored procedures:** Harder to test, no version control, no lineage
- **Python transformations (pandas/PySpark):** More flexibility but overkill for SQL-expressible transformations, harder for analysts to contribute
- **Raw SQL scripts:** No testing framework, no dependency management, no documentation

**Tradeoff:** Team needs to learn dbt if not already using it. Mitigated by dbt's low learning curve for anyone who knows SQL.

---

## ADR-005: Schema-on-Read for Ingestion

**Decision:** Ingest raw data into VARIANT (JSON) columns in bronze layer, validate schema at the silver layer transformation.

**Context:** BBR states "upstream schemas change occasionally without notice." If we enforce schema at ingestion, a schema change breaks the pipeline before we can even see the data. Schema-on-read lets us land the data, detect drift, and decide how to handle it.

**Alternatives Considered:**
- **Schema-on-write (strict ingestion):** Fails fast but any upstream change breaks the entire pipeline, blocks all downstream processing
- **Schema registry (Confluent-style):** Appropriate for streaming architectures, over-engineered for daily batch

**Tradeoff:** Pushes schema validation to the transformation layer, meaning invalid data could sit in bronze undetected until dbt runs. Mitigated by running schema drift detection checks immediately after ingestion (before transformation).

---

## ADR-006: Parallel DAG Branches for Data Sources

**Decision:** Process portfolio positions, market data, and reference data in independent parallel branches, joining only at the gold layer.

**Context:** The three data sources have different schedules, different failure modes, and different owners. If market data API is down, it should NOT block portfolio position processing.

**Alternatives Considered:**
- **Sequential processing:** Simpler to reason about but creates unnecessary dependencies — a market data delay blocks everything
- **Fully event-driven:** Each source triggers downstream processing on arrival — introduces complexity in coordination

**Tradeoff:** More complex DAG structure, harder to reason about join timing (what if positions arrive but market data hasn't refreshed yet?). Mitigated by using a "wait for all" task before gold layer joins, with a timeout that falls back to last-known-good market data.

---

## ADR-007: Python API Client with Retry + Backoff for Market Data

**Decision:** Use a Python HTTP client (httpx) with exponential backoff retries, rate limit handling, and staleness detection for the market data vendor API.

**Context:** Market data APIs are notoriously unreliable (rate limits, timeouts, partial responses). A production client needs to handle: transient failures (retry with exponential backoff), rate limiting (respect Retry-After headers), and partial/stale responses (validate per-record, not per-batch).

**Current Implementation:**
- Exponential backoff retries via tenacity (3 attempts, 2s–30s)
- Rate limit handling (429 status + Retry-After header)
- Staleness detection (quote as_of_date must match requested date)
- Pydantic validation of API response shape
- Quality gate: null price rate, stale quotes, duplicate symbols

**Future Enhancement — Circuit Breaker:** For sustained vendor outages, a circuit breaker pattern (e.g., pybreaker) would fail fast after N consecutive failures rather than retrying each call. Not implemented yet because the daily batch pattern has a natural timeout via Airflow's task-level SLA — if the API is down for 30+ minutes, the DAG alerts and falls back to last-known-good data. A circuit breaker adds value if we move to more frequent intraday refreshes.

**Alternatives Considered:**
- **Simple requests + try/except:** Insufficient for production — no backoff, no structured error handling
- **Vendor SDK:** If available, may hide implementation details and limit customization of retry/validation behavior
- **Message queue (SQS/Kafka) buffered ingestion:** More resilient but over-engineered for a daily batch API pull

**Tradeoff:** Custom code to maintain. Mitigated by using well-tested libraries (tenacity for retries, httpx for async support) and keeping the client modular/testable.

---

## ADR-008: SCD Type 2 for Security Master

**Decision:** Track security master changes using Slowly Changing Dimension Type 2 (effective_from, effective_to, is_current).

**Context:** Operations team manually updates the security master. Schema and definitions evolve over time. For auditability, we need to know what the security master looked like on any given date (point-in-time correctness). If a security's sector classification changes, historical reports should still reflect the old classification for past dates.

**Alternatives Considered:**
- **SCD Type 1 (overwrite):** Simpler but loses history — can't answer "what sector was this security in last quarter?"
- **Full daily snapshots:** Simple but wasteful storage — most records don't change daily
- **SCD Type 3 (previous value column):** Only tracks one prior value, insufficient for evolving reference data

**Tradeoff:** More complex transformation logic, join complexity increases (must join on effective date range). Acceptable for a wealth management firm where point-in-time accuracy is a regulatory concern.

---

## ADR-009: dbt Model Design — Staging, Marts, and Dual Outputs

**Decision:** Implement the dbt project with three staging models (one per source), two mart models (one dashboard fact table, one analyst view), and one custom data test.

**Context:** The pipeline has three independent data sources that converge at the gold layer, and the case study specifies two distinct outputs: a presentation layer for dashboards and a dataset for ad hoc analyst queries. The dbt project must bridge the gap between Python ingestion and dashboard consumption while remaining auditable, testable, and maintainable.

### Staging Layer Decisions

**One staging model per source, not per business entity.** Each staging model maps 1:1 to a Bronze source table. This follows dbt's recommended pattern — staging models are the single point where raw data gets typed, deduplicated, and cleaned. Downstream models never reference Bronze directly.

**Materialization: `table` for positions and market data, `incremental` for security master.** Positions and market data are rebuilt daily (today's data only, filtered by `run_date` var). The security master is incremental because it maintains SCD Type 2 state — each run MERGEs new records into the persistent dimension rather than replacing it.

**Deduplication via QUALIFY, not CTE + filter.** Snowflake's `QUALIFY` clause applies window function filters in a single pass. Cleaner than the standard approach of wrapping in a CTE and filtering `WHERE row_num = 1`. Demonstrates Snowflake fluency.

**Correction handling in `stg_positions`:** `ORDER BY is_correction DESC, _loaded_at DESC` ensures corrections always override originals, and among multiple corrections the latest wins. This connects directly to `portfolio_loader.py`'s `is_correction` flag.

**VARIANT extraction in `stg_market_data`:** The market data staging model extracts typed fields from a VARIANT JSON column (`raw_data:symbol::VARCHAR`). This is where schema-on-read (ADR-005) becomes schema-on-transform — if the vendor adds a new JSON field, ingestion doesn't break. We promote fields into Silver explicitly.

**SCD Type 2 completion in `stg_security_master`:** The Python loader (`security_master_loader.py`) prepares SCD records — classifying changes, validating CUSIPs, running quality gates. The staging model receives pre-classified records and MERGEs them using `unique_key = ['security_id', 'effective_from']`. The split is intentional: quality gates run in Python (before load), persistence runs in dbt (after load).

**Alternatives Considered for SCD:**
- **dbt snapshot:** Native SCD Type 2 support with `check_cols` strategy. Simpler, but no quality gate on change rate or CUSIP validation before data enters the warehouse. For operations-maintained reference data in wealth management, the pre-load gate matters.
- **Full Python SCD management:** Change detection + write to final table, bypassing dbt. Works but loses dbt's testing framework, lineage, and version control for the transformation.

### Mart Layer Decisions

**Two mart models serving two distinct audiences.** The case study spec requires two outputs — a dashboard presentation layer and an analyst ad hoc dataset. These have fundamentally different access patterns:

| Concern | `fct_daily_portfolio` | `analytics_positions_detail` |
|---------|----------------------|------------------------------|
| Schema | `presentation` | `analytics` |
| Materialization | `incremental` — append today's data | `view` — always current, no refresh |
| Date scope | Today (filtered by incremental logic) | All historical dates |
| Column scope | Dashboard-focused subset | All reference data fields exposed |
| Audience | BI tool / dashboard | Analysts writing SQL directly |

**`fct_daily_portfolio` is incremental with `unique_key = 'position_key'`.** This means corrections trigger a MERGE (upsert), not a blind INSERT. Combined with weekly `--full-refresh`, this balances performance with data accuracy.

**`analytics_positions_detail` is a view, not a table.** Analysts need all historical data, and materializing the full history daily would be expensive and unnecessary. A view reads live from Silver — always current, zero maintenance. The tradeoff is query performance (no pre-computed results), which is acceptable for ad hoc exploration where analysts expect query times in seconds, not milliseconds.

**LEFT JOIN strategy in both marts.** Positions LEFT JOIN to prices and reference data. A client position must never vanish from a report because of a missing price or an unresolved security_id. The mart includes `has_market_price` and `has_reference_data` boolean flags so the dashboard can show "pending" status rather than silently dropping rows.

**SCD-aware join for reference data.** The join `positions.as_of_date BETWEEN refdata.effective_from AND COALESCE(refdata.effective_to, '9999-12-31')` ensures historical reports reflect the classification that was active on that date. This is the payoff of ADR-008's SCD Type 2 decision.

### Testing Decisions

**Generic tests on surrogate keys and critical fields.** `unique` + `not_null` on every surrogate key, `not_null` on business-critical fields (`account_id`, `security_id`, `quantity`, `as_of_date`). These are table stakes.

**`accepted_values` on currency with `severity: warn`.** A new currency code shouldn't block the pipeline — it should alert. This mirrors the blocking-vs-warning pattern used throughout the Python loaders.

**`relationships` test on `security_id` with `severity: warn`.** New securities legitimately appear in positions before ops adds them to the master. Same rationale as `security_master_loader.py`'s `referential_integrity_gaps` (non-blocking). Consistency across layers.

**Custom test `assert_aum_day_over_day` for financial domain validation.** Generic dbt tests validate structure. This test validates business meaning — total AUM shouldn't swing 10%+ overnight. Uses `LAG()` window function to compare consecutive days. Threshold is configurable via `var('aum_change_threshold')`. Returns failure rows (dbt convention: rows returned = failures, zero rows = pass).

**Alternatives Considered for Testing:**
- **Great Expectations / Soda:** More expressive statistical checks (distribution, anomaly detection). Adds operational complexity (another tool to deploy and monitor). Decision: start with dbt tests (covers ~80% of needs), add Soda later if statistical validation gaps emerge.
- **dbt unit tests (v1.8+):** Test transformation logic with mock inputs. Valuable for complex business logic but premature for this project scope.

**Tradeoff:** The dbt test suite validates structure and one aggregate metric. It does not validate statistical distributions, data freshness at the presentation layer, or cross-day trend anomalies beyond AUM. This is a deliberate scope decision — the Python loaders already handle source-level validation (staleness, schema drift, change rate), and adding redundant checks in dbt would complicate without adding safety.

---

## ADR-010: Bronze Layer Archival — Apache Iceberg on Azure Data Lake Storage Gen2

**Decision:** Use Apache Iceberg tables backed by Azure Data Lake Storage Gen2 (ADLS Gen2) for the bronze layer, with Azure Lifecycle Management policies to tier aged data to Archive storage automatically.

**Context:** The append-only bronze layer grows indefinitely by design — we never delete or overwrite raw data. In wealth management, SEC Rule 17a-4 and related regulations require retention of books and records for 6-7+ years. BBR operates on Azure. Storing years of historical snapshots in active Snowflake-managed storage is cost-prohibitive and unnecessary — this data is rarely accessed but must be retrievable.

**Why Iceberg on ADLS Gen2 (not manual export):**
An earlier approach considered orchestrating periodic `COPY INTO` exports from Snowflake to cold storage with a custom manifest table. Iceberg eliminates that operational overhead entirely:

- **Data lands in your ADLS Gen2 account from day one** as open Parquet files. No export step needed — the files are already there.
- **Iceberg metadata is the manifest.** Every snapshot tracks which files belong to it, row counts, partition stats. No custom tracking table.
- **Azure Lifecycle Management policies apply directly to the underlying blobs.** Tiering is infrastructure-level, not pipeline-level — no Airflow DAG required.
- **Queryable outside Snowflake.** Azure Synapse Serverless SQL, Spark, or any Iceberg-compatible engine can read the data without Snowflake compute — critical for cost-effective audit queries on aged data.
- **ADLS Gen2 hierarchical namespace** provides true directory semantics, which maps naturally to Iceberg's partition layout.

**Proposed Lifecycle:**
- **0-90 days:** Hot tier — queryable via Snowflake Iceberg tables and Synapse Serverless
- **90 days - 1 year:** Cool tier (Azure Lifecycle Management auto-transitions) — slightly higher access latency, ~50% storage cost reduction
- **1-7+ years:** Archive tier — retrieval within hours (standard) or up to 15 hours (high priority rehydration), lowest cost per TB

**Storage Layout:**
```
abfss://bbr-data-lake@<account>.dfs.core.windows.net/
  bronze/
    portfolio_positions/year=2026/month=03/day=04/*.parquet
    market_data/year=2026/month=03/day=04/*.parquet
    reference_data/year=2026/month=03/day=04/*.parquet
```

**Azure Lifecycle Management Rule (applied at container level):**
```json
{
  "rules": [
    {
      "name": "bronze-tiering",
      "type": "Lifecycle",
      "definition": {
        "filters": { "prefixMatch": ["bronze/"] },
        "actions": {
          "baseBlob": {
            "tierToCool": { "daysAfterModificationGreaterThan": 90 },
            "tierToArchive": { "daysAfterModificationGreaterThan": 365 }
          }
        }
      }
    }
  ]
}
```

**Restore Procedure (for reprocessing or audit):**
1. Identify affected partitions via Iceberg metadata catalog
2. Rehydrate archived blobs: `az storage blob set-tier --tier Hot` (standard priority: ~15 hours)
3. Once rehydrated, query directly via Snowflake Iceberg table or Synapse Serverless
4. No re-ingestion step — data is already in the correct format and location

**Layer Strategy:**
- **Bronze → Iceberg on ADLS Gen2** (write-once, read-rarely, archival-friendly)
- **Silver/Gold → Native Snowflake tables** (frequently queried by dbt and dashboards, benefit from Snowflake's query optimizer, micro-partitioning, and clustering)

**Alternatives Considered:**
- **Manual export to Azure Blob:** Custom Airflow DAG for monthly `COPY INTO` exports, manifest table in Snowflake, manual restore procedure. Works but high operational burden — replaced by Iceberg's architecture-level solution.
- **Snowflake long-term storage (automatic after 90 days):** Zero-effort — Snowflake reduces cost automatically. But still more expensive per TB than ADLS Archive tier, data is in proprietary format (no external query access), and doesn't provide an independent backup outside the warehouse.
- **Delta Lake on ADLS Gen2:** Comparable open table format, strong Azure/Databricks integration. However, Snowflake's Iceberg support is more mature than its Delta support, and Iceberg has broader cross-engine compatibility (Synapse, Spark, Trino, Flink).
- **Delete old data after retention period:** Violates the immutable-raw-layer principle and creates compliance risk.

**Tradeoff:** Iceberg tables have slightly higher write overhead than native Snowflake tables (Parquet file management, metadata commits). Acceptable for bronze because write performance is not the bottleneck — the 2-hour SLA is dominated by transformation, not ingestion. The operational simplicity and cost savings at multi-year scale far outweigh the write overhead.

**When to revisit:** If Snowflake deprecates or significantly changes Iceberg table support, or if BBR's data volumes are small enough that Snowflake's native long-term storage pricing is competitive with ADLS Archive tier.

---

## ADR-011: Azure Infrastructure and Operational Deployment

**Decision:** Deploy the pipeline on Microsoft Azure using Astronomer Astro for managed Airflow orchestration, Snowflake on Azure for all data storage and transformation compute, ADLS Gen2 for bronze layer archival (per ADR-010), Azure Key Vault for secrets management, and Azure Monitor with Log Analytics for observability.

**Context:** BBR operates on Azure. The pipeline needs production orchestration, secrets management, observability, and a backfill/rerun strategy. Azure Data Factory offered a managed Airflow feature (Workflow Orchestration Manager), but Microsoft deprecated it — no new instances after January 1, 2026, with migration recommended to Apache Airflow in Microsoft Fabric.

**Orchestration — Astronomer Astro (over ADF Managed Airflow and self-hosted):**
Astro is an Azure Native ISV service — first-class in the Azure Portal, billed as a line item on the Azure invoice, supports Azure Private Link for network isolation. BBR is a wealth management firm, not a platform engineering shop — they should run pipelines, not operate Kubernetes clusters.

- vs. ADF Workflow Orchestration Manager: deprecated, no new instances after Jan 2026
- vs. Airflow on AKS (self-hosted): operational burden of K8s cluster management, Airflow version upgrades, scheduler/worker scaling — none of which is BBR's core competency
- vs. Airflow in Microsoft Fabric: Fabric is a broader analytics platform BBR may not have adopted; Astro is purpose-built for Airflow with less ecosystem lock-in

**Compute Model — No standalone VMs:**
Pipeline compute happens in two places only: Airflow workers (managed by Astro) execute Python loaders and trigger dbt runs; Snowflake warehouses execute all SQL transformation. No Azure VMs or container instances needed for the pipeline itself. Snowflake warehouses are sized per workload:
- `bbr_pipeline_wh` (MEDIUM): daily pipeline execution
- `bbr_backfill_wh` (X-LARGE): spun up on-demand for backfills, auto-suspended after 5 minutes, dropped after use
- `bbr_analyst_wh` (SMALL): analyst ad hoc queries against the analytics schema

**Secrets Management — Azure Key Vault:**
API keys (`MARKET_DATA_API_KEY`, `MARKET_DATA_BASE_URL`), Snowflake credentials, and Slack webhook URLs stored in Key Vault. Astro natively integrates with Key Vault as a secrets backend — Airflow Variables and Connections resolve from Key Vault at runtime, never stored in Airflow's metadata database or in code.

**Observability — Azure Monitor + Log Analytics:**
- Python loader structured logs (`logger.info("...", extra={...})`) forwarded from Astro to Azure Monitor Log Analytics workspace. Queryable via KQL: `AppTraces | where Properties.batch_id == "abc123"`.
- Airflow metrics (task duration, success/failure, SLA misses) exported via StatsD to Azure Monitor Metrics.
- dbt test results surfaced as Airflow task success/failure — a failing dbt test fails the Airflow task, which triggers the alert chain.
- Custom quality metrics (null_price_rate, change_rate, stale_quote_count) logged as structured events for trend analysis.

**Alerting — Tiered routing via Airflow callbacks:**
- P1 (pipeline blocked): `on_failure_callback` → PagerDuty → on-call engineer
- P2 (quality degraded): `on_failure_callback` with severity tag → Slack data-engineering channel
- P3 (anomaly): daily digest aggregated from Log Analytics → morning standup review

**Backfill Procedure:**
1. Identify date range and affected sources
2. Spin up dedicated `bbr_backfill_wh` (X-LARGE) to avoid competing with daily pipeline
3. Execute via Airflow: `airflow dags backfill bbr_daily_pipeline --start-date --end-date --reset-dagruns`
4. Each DAG run passes `run_date` to dbt via `--vars`
5. Run `dbt run --select fct_daily_portfolio --full-refresh` for multi-day ranges (full rebuild faster than N incremental MERGEs)
6. Validate with `dbt test`
7. Drop backfill warehouse, notify stakeholders

**Rerun Safety:**
Pipeline is idempotent at every layer — reruns are safe by design:
- Python loaders produce the same output for the same input (SHA-256 file hashing detects duplicates)
- Bronze COPY INTO uses Snowflake's file metadata tracking to prevent duplicate loads
- dbt staging models use QUALIFY dedup — reprocessed rows are deduplicated
- fct_daily_portfolio uses MERGE with unique_key — reruns update, not duplicate

Task-level reruns (clear a single failed Airflow task) are the common case. DAG-level reruns (clear entire DAG run) used when failure was early in the pipeline. Backfills used for historical date ranges.

**CI/CD — GitHub Actions:**
- PR triggers: `dbt build` against Snowflake zero-copy clone, all tests must pass, `dbt docs generate` for documentation
- Merge to main triggers production deployment via Astro CLI
- Python code changes: unit tests run in CI (mocked inputs, no database needed)

**Networking — Azure VNet + Private Link:**
- Astro workers connect to Snowflake via Azure Private Link (no public internet)
- Key Vault accessed via VNet service endpoint
- ADLS Gen2 accessed via VNet service endpoint
- All data in transit encrypted, all data at rest encrypted via Azure-managed keys

**Alternatives Considered:**
- **AWS (MWAA + Redshift + S3):** Viable but BBR operates on Azure — cross-cloud adds latency, complexity, and compliance concerns
- **Azure Data Factory native (no Airflow):** ADF's pipeline model is less expressive than Airflow DAGs for complex branching, retry policies, and Python operator integration
- **Databricks on Azure:** Strong for ML workloads but overkill for a BI/reporting pipeline; adds platform complexity without corresponding benefit

**Tradeoff:** Astro adds a third-party vendor dependency alongside Snowflake. Mitigated by Astro's Azure-native integration (Portal, billing, Private Link), Astronomer's strategic partnership with Microsoft, and the fact that Airflow DAGs are portable — if Astro becomes untenable, the same DAGs run on any Airflow deployment.