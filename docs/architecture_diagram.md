# Architecture Diagram — BBR Daily Investment Pipeline

## Full Pipeline Architecture

```mermaid
graph LR
    %% ──────────────────────────────────────
    %% DATA SOURCES
    %% ──────────────────────────────────────
    subgraph SOURCES["DATA SOURCES"]
        direction TB
        S1["📄 Portfolio Positions<br/><i>CSV file · 6am ET</i>"]
        S2["🌐 Market Data<br/><i>Vendor API · httpx</i>"]
        S3["🏢 Security Master<br/><i>Ops-maintained table</i>"]
    end

    %% ──────────────────────────────────────
    %% PYTHON INGESTION LAYER
    %% ──────────────────────────────────────
    subgraph PYTHON["PYTHON LOADERS  ·  Validate + Extract"]
        direction TB
        P1["portfolio_loader.py<br/>─────────────────<br/>Schema drift detection<br/>MV reconciliation<br/>SHA-256 dedup<br/>Correction flagging"]
        P2["market_data_client.py<br/>─────────────────<br/>Retry + exponential backoff<br/>Rate limit handling<br/>Staleness detection<br/>Pydantic validation"]
        P3["security_master_loader.py<br/>─────────────────<br/>Change detection (diff)<br/>CUSIP Luhn check digit<br/>Change rate circuit breaker<br/>SCD Type 2 record prep"]
    end

    subgraph QG1["QUALITY GATE 1"]
        direction TB
        Q1["QualityReport<br/>is_acceptable?"]
    end

    %% ──────────────────────────────────────
    %% BRONZE LAYER
    %% ──────────────────────────────────────
    subgraph BRONZE["BRONZE  ·  Immutable Raw Storage"]
        direction TB
        B1[("raw_positions<br/><i>typed columns</i>")]
        B2[("raw_market_data<br/><i>VARIANT JSON</i>")]
        B3[("raw_security_master<br/><i>SCD records</i>")]
    end

    %% ──────────────────────────────────────
    %% SILVER LAYER (dbt staging)
    %% ──────────────────────────────────────
    subgraph SILVER["SILVER  ·  dbt Staging Models"]
        direction TB
        ST1["stg_positions<br/>─────────────────<br/>Type casting<br/>QUALIFY dedup<br/>Corrections override<br/>Surrogate key"]
        ST2["stg_market_data<br/>─────────────────<br/>VARIANT extraction<br/>Schema-on-transform<br/>QUALIFY dedup"]
        ST3["stg_security_master<br/>─────────────────<br/>Incremental MERGE<br/>SCD Type 2 persistence<br/>effective_from / effective_to"]
    end

    subgraph QG2["QUALITY GATE 2"]
        direction TB
        Q2["dbt tests<br/>unique · not_null<br/>accepted_values<br/>relationships"]
    end

    %% ──────────────────────────────────────
    %% GOLD LAYER (dbt marts)
    %% ──────────────────────────────────────
    subgraph GOLD["GOLD  ·  Cross-Source Join"]
        direction TB
        G1["fct_daily_portfolio<br/>─────────────────<br/>positions × prices × ref data<br/>LEFT JOINs (never drop rows)<br/>SCD-aware date range join<br/>has_market_price flag<br/>has_reference_data flag<br/>derived_market_value"]
    end

    subgraph QG3["QUALITY GATE 3"]
        direction TB
        Q3["assert_aum_day_over_day<br/>±10% threshold<br/>Custom dbt data test"]
    end

    %% ──────────────────────────────────────
    %% OUTPUTS
    %% ──────────────────────────────────────
    subgraph OUTPUTS["PIPELINE OUTPUTS"]
        direction TB
        O1["🖥️ presentation schema<br/>─────────────────<br/>fct_daily_portfolio<br/><i>Incremental table</i><br/><i>Dashboard-ready</i>"]
        O2["📊 analytics schema<br/>─────────────────<br/>analytics_positions_detail<br/><i>View · all history</i><br/><i>Ad hoc SQL queries</i>"]
    end

    %% ──────────────────────────────────────
    %% FLOW CONNECTIONS
    %% ──────────────────────────────────────
    S1 --> P1
    S2 --> P2
    S3 --> P3

    P1 --> Q1
    P2 --> Q1
    P3 --> Q1

    Q1 -->|pass| B1
    Q1 -->|pass| B2
    Q1 -->|pass| B3

    B1 --> ST1
    B2 --> ST2
    B3 --> ST3

    ST1 --> Q2
    ST2 --> Q2
    ST3 --> Q2

    Q2 -->|pass| G1

    G1 --> Q3

    Q3 -->|pass| O1
    Q3 -->|pass| O2

    %% ──────────────────────────────────────
    %% STYLING
    %% ──────────────────────────────────────
    classDef sourceStyle fill:#f0f4ff,stroke:#4a6cf7,stroke-width:2px,color:#1a1a2e
    classDef pythonStyle fill:#fff7ed,stroke:#f59e0b,stroke-width:2px,color:#1a1a2e
    classDef bronzeStyle fill:#fef3c7,stroke:#d97706,stroke-width:2px,color:#1a1a2e
    classDef silverStyle fill:#ecfdf5,stroke:#10b981,stroke-width:2px,color:#1a1a2e
    classDef goldStyle fill:#fefce8,stroke:#eab308,stroke-width:2px,color:#1a1a2e
    classDef outputStyle fill:#f0fdf4,stroke:#22c55e,stroke-width:2px,color:#1a1a2e
    classDef gateStyle fill:#fef2f2,stroke:#ef4444,stroke-width:2px,color:#991b1b

    class S1,S2,S3 sourceStyle
    class P1,P2,P3 pythonStyle
    class B1,B2,B3 bronzeStyle
    class ST1,ST2,ST3 silverStyle
    class G1 goldStyle
    class O1,O2 outputStyle
    class Q1,Q2,Q3 gateStyle
```

## Orchestration Layer (Airflow DAG)

```mermaid
graph LR
    subgraph AIRFLOW["AIRFLOW DAG  ·  Astronomer Astro on Azure"]

        subgraph BRANCH_A["Branch A: Positions"]
            A1[FileSensor<br/>positions file] --> A2[portfolio_loader.py<br/>validate + ingest] --> A3[dbt run<br/>stg_positions]
        end

        subgraph BRANCH_B["Branch B: Market Data"]
            B1[PythonOperator<br/>fetch market data] --> B2[market_data_client.py<br/>validate + ingest] --> B3[dbt run<br/>stg_market_data]
        end

        subgraph BRANCH_C["Branch C: Reference Data"]
            C1[PythonOperator<br/>snapshot security master] --> C2[security_master_loader.py<br/>validate + ingest] --> C3[dbt run<br/>stg_security_master]
        end

        A3 --> CONVERGE[Wait for all<br/>branches]
        B3 --> CONVERGE
        C3 --> CONVERGE

        CONVERGE --> DBT_GOLD[dbt run<br/>fct_daily_portfolio]
        DBT_GOLD --> DBT_TEST[dbt test<br/>all models]
        DBT_TEST --> NOTIFY[Slack notification<br/>Dashboard ready ✓]
    end

    classDef branchA fill:#dbeafe,stroke:#3b82f6,stroke-width:1px
    classDef branchB fill:#fef3c7,stroke:#f59e0b,stroke-width:1px
    classDef branchC fill:#dcfce7,stroke:#22c55e,stroke-width:1px
    classDef converge fill:#f3e8ff,stroke:#9333ea,stroke-width:2px
    classDef notify fill:#ecfdf5,stroke:#10b981,stroke-width:2px

    class A1,A2,A3 branchA
    class B1,B2,B3 branchB
    class C1,C2,C3 branchC
    class CONVERGE converge
    class NOTIFY notify
```

## Timeline

```mermaid
gantt
    title Daily Pipeline Execution Timeline
    dateFormat HH:mm
    axisFormat %H:%M

    section Positions
    File sensor active           :a1, 06:00, 15min
    portfolio_loader.py          :a2, after a1, 10min
    dbt stg_positions            :a3, after a2, 10min

    section Market Data
    market_data_client.py        :b1, 06:00, 15min
    dbt stg_market_data          :b2, after b1, 10min

    section Reference Data
    security_master_loader.py    :c1, 06:00, 10min
    dbt stg_security_master      :c2, after c1, 10min

    section Gold Layer
    fct_daily_portfolio          :g1, 06:45, 15min
    dbt test (all models)        :g2, after g1, 10min
    Dashboard ready              :milestone, 07:30, 0min

    section SLA
    8am SLA deadline             :crit, milestone, 08:00, 0min
```

## Infrastructure (Azure)

```mermaid
graph TB
    subgraph AZURE["MICROSOFT AZURE"]

        subgraph ORCHESTRATION["Orchestration"]
            ASTRO["Astronomer Astro<br/><i>Managed Airflow</i><br/><i>Azure Native ISV</i>"]
        end

        subgraph COMPUTE["Data Warehouse"]
            SF["Snowflake on Azure"]
            WH1["bbr_pipeline_wh<br/><i>MEDIUM · daily runs</i>"]
            WH2["bbr_backfill_wh<br/><i>X-LARGE · on-demand</i>"]
            WH3["bbr_analyst_wh<br/><i>SMALL · ad hoc queries</i>"]
            SF --- WH1
            SF --- WH2
            SF --- WH3
        end

        subgraph STORAGE["Archival Storage"]
            ADLS["ADLS Gen2<br/><i>Bronze archival</i><br/><i>Apache Iceberg tables</i>"]
            HOT["Hot tier<br/><i>0-90 days</i>"]
            COOL["Cool tier<br/><i>90d - 1yr</i>"]
            ARCHIVE["Archive tier<br/><i>1-7+ years</i>"]
            ADLS --- HOT
            ADLS --- COOL
            ADLS --- ARCHIVE
        end

        subgraph SECURITY["Secrets"]
            KV["Azure Key Vault<br/><i>API keys, SF creds</i><br/><i>Slack webhooks</i>"]
        end

        subgraph OBSERVABILITY["Observability"]
            MON["Azure Monitor<br/>+ Log Analytics"]
            PD["PagerDuty<br/><i>P1: pipeline blocked</i>"]
            SLACK["Slack<br/><i>P2: quality degraded</i>"]
            DIGEST["Daily digest<br/><i>P3: anomalies</i>"]
            MON --> PD
            MON --> SLACK
            MON --> DIGEST
        end

        subgraph CICD["CI/CD"]
            GH["GitHub Actions<br/><i>dbt build on PR</i><br/><i>Deploy on merge</i>"]
        end

        ASTRO -->|"Private Link"| SF
        ASTRO -->|"VNet endpoint"| KV
        SF -->|"Iceberg tables"| ADLS
        ASTRO -->|"structured logs"| MON
        GH -->|"deploy"| ASTRO
    end

    classDef astroStyle fill:#e0e7ff,stroke:#6366f1,stroke-width:2px
    classDef sfStyle fill:#dbeafe,stroke:#3b82f6,stroke-width:2px
    classDef storageStyle fill:#fef3c7,stroke:#d97706,stroke-width:2px
    classDef secStyle fill:#fce7f3,stroke:#ec4899,stroke-width:2px
    classDef obsStyle fill:#ecfdf5,stroke:#10b981,stroke-width:2px
    classDef ciStyle fill:#f3e8ff,stroke:#9333ea,stroke-width:2px

    class ASTRO astroStyle
    class SF,WH1,WH2,WH3 sfStyle
    class ADLS,HOT,COOL,ARCHIVE storageStyle
    class KV secStyle
    class MON,PD,SLACK,DIGEST obsStyle
    class GH ciStyle
```
