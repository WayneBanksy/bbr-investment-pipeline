"""BBR Daily Investment & Operations Pipeline.

Orchestrates three parallel ingestion branches (positions, market data,
security master), runs dbt staging → mart transformations, executes the
AUM circuit-breaker test, and notifies stakeholders.

Schedule: 6:00 AM ET, weekdays only (M-F).
SLA: all tasks complete by 8:00 AM ET.
"""

from __future__ import annotations

import logging
from datetime import date, datetime, timedelta
from pathlib import Path

from airflow import DAG
from airflow.decorators import task
from airflow.exceptions import AirflowException
from airflow.models import Variable
from airflow.operators.bash import BashOperator
from airflow.operators.empty import EmptyOperator
from airflow.sensors.filesystem import FileSensor

# -- Project loaders (on PYTHONPATH via Airflow plugins or DAG-relative import)
from code.market_data_client import MarketDataClient, MarketDataConfig
from code.portfolio_loader import PortfolioConfig, PortfolioLoader
from code.security_master_loader import SecurityMasterConfig, SecurityMasterLoader

logger = logging.getLogger(__name__)

# ---------------------------------------------------------------------------
# Constants
# ---------------------------------------------------------------------------
DAG_ID = "bbr_daily_pipeline"
DBT_PROJECT_DIR = str(Path(__file__).resolve().parent.parent / "dbt")
POSITIONS_EXTRACT_DIR = "{{ var.value.positions_extract_dir }}"
MARKET_DATA_SYMBOLS = ["AAPL", "MSFT", "GOOGL", "JPM", "JNJ", "XOM"]

DEFAULT_ARGS = {
    "owner": "data-engineering",
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
    "execution_timeout": timedelta(minutes=30),
}

# ---------------------------------------------------------------------------
# Callbacks
# ---------------------------------------------------------------------------

def on_failure_callback(context: dict) -> None:
    """Log structured failure context; send alert to ops channel."""
    ti = context["task_instance"]
    logger.error(
        "Task failed",
        extra={
            "dag_id": ti.dag_id,
            "task_id": ti.task_id,
            "run_id": context["run_id"],
            "execution_date": str(context["logical_date"]),
            "exception": str(context.get("exception", "")),
        },
    )
    # In production: send Slack / PagerDuty alert via webhook
    # webhook_url = Variable.get("slack_webhook_url", default_var=None)
    # if webhook_url: httpx.post(webhook_url, json={...})


def sla_miss_callback(dag, task_list, blocking_task_list, slas, blocking_tis) -> None:
    """Escalation alert when pipeline misses the 8:00 AM ET SLA."""
    logger.critical(
        "SLA MISS — dashboard data not available by 8:00 AM ET",
        extra={
            "dag_id": dag.dag_id,
            "missed_tasks": [str(t) for t in task_list],
            "blocking_tasks": [str(t) for t in blocking_task_list],
        },
    )
    # In production: page on-call engineer via PagerDuty


# ---------------------------------------------------------------------------
# TaskFlow functions — each calls a loader, gates on quality, returns report
# ---------------------------------------------------------------------------

@task
def ingest_positions(run_date: str) -> dict:
    """Load daily position extract and enforce quality gate."""
    config = PortfolioConfig(
        extract_dir=Path(Variable.get("positions_extract_dir")),
        file_date=date.fromisoformat(run_date),
    )
    loader = PortfolioLoader(config)
    records, report = loader.load()

    logger.info("Positions quality report", extra=report.as_log_dict())
    if not report.is_acceptable:
        raise AirflowException(f"Positions quality gate failed: {report.as_log_dict()}")

    # In production: write to Snowflake bronze layer
    # snowflake_hook.run("COPY INTO bronze.raw_positions FROM @positions_stage ...")
    return report.as_log_dict()


@task
def fetch_market_data(run_date: str) -> dict:
    """Fetch vendor quotes via API and enforce quality gate."""
    config = MarketDataConfig()
    with MarketDataClient(config) as client:
        quotes, report = client.fetch_quotes(
            symbols=MARKET_DATA_SYMBOLS,
            as_of=date.fromisoformat(run_date),
        )

    logger.info("Market data quality report", extra=report.as_log_dict())
    if not report.is_acceptable:
        raise AirflowException(f"Market data quality gate failed: {report.as_log_dict()}")

    # In production: write JSON to Snowflake bronze layer as VARIANT
    # snowflake_hook.run("INSERT INTO bronze.raw_market_data SELECT PARSE_JSON(...)")
    return report.as_log_dict()


@task
def ingest_security_master(run_date: str) -> dict:
    """Diff current vs. previous security master snapshot, enforce quality gate."""
    # In production: query Snowflake for current + previous snapshots
    # current_snapshot = snowflake_hook.get_records("SELECT * FROM ops.security_master")
    # previous_snapshot = snowflake_hook.get_records("SELECT * FROM bronze.raw_security_master WHERE ...")
    current_snapshot: list[dict] = []   # placeholder — populated by upstream query
    previous_snapshot: list[dict] = []  # placeholder — populated by upstream query

    config = SecurityMasterConfig(as_of_date=date.fromisoformat(run_date))
    loader = SecurityMasterLoader(config)
    records, report = loader.process(current_snapshot, previous_snapshot)

    logger.info("Security master change report", extra=report.as_log_dict())
    if not report.is_acceptable:
        raise AirflowException(f"Security master quality gate failed: {report.as_log_dict()}")

    # In production: MERGE SCD records into bronze.raw_security_master
    return report.as_log_dict()


@task
def notify_complete(
    positions_report: dict,
    market_data_report: dict,
    security_master_report: dict,
) -> None:
    """Build summary from upstream quality reports and notify stakeholders."""
    summary = {
        "pipeline": DAG_ID,
        "completed_at": datetime.utcnow().isoformat(),
        "sources": {
            "positions": positions_report,
            "market_data": market_data_report,
            "security_master": security_master_report,
        },
    }
    logger.info("Pipeline complete — all quality gates passed", extra=summary)

    # In production: post summary to Slack #data-pipeline-alerts
    # webhook_url = Variable.get("slack_webhook_url", default_var=None)
    # if webhook_url:
    #     httpx.post(webhook_url, json={"text": json.dumps(summary, indent=2)})


# ---------------------------------------------------------------------------
# DAG definition
# ---------------------------------------------------------------------------
with DAG(
    dag_id=DAG_ID,
    description="Daily Investment & Operations Dashboard pipeline — positions, market data, security master → dbt → presentation layer",
    schedule="0 6 * * 1-5",  # 6:00 AM ET, weekdays
    start_date=datetime(2026, 3, 1),
    catchup=False,
    max_active_runs=1,
    default_args=DEFAULT_ARGS,
    on_failure_callback=on_failure_callback,
    sla_miss_callback=sla_miss_callback,
    tags=["daily", "investment", "dashboard"],
) as dag:

    # -- Branch 1: Positions (file sensor → ingest → dbt staging) -----------
    sense_positions_file = FileSensor(
        task_id="sense_positions_file",
        filepath=POSITIONS_EXTRACT_DIR,
        poke_interval=60,
        timeout=60 * 60,  # wait up to 1 hour for file arrival
        mode="reschedule",  # free worker slot while waiting
    )

    positions_report = ingest_positions(run_date="{{ ds }}")
    sense_positions_file >> positions_report

    dbt_stg_positions = BashOperator(
        task_id="dbt_stg_positions",
        bash_command=(
            f"cd {DBT_PROJECT_DIR} && "
            "dbt run --select stg_positions "
            "--vars '{\"run_date\": \"{{ ds }}\"}'"
        ),
    )
    positions_report >> dbt_stg_positions

    # -- Branch 2: Market Data (API fetch → dbt staging) --------------------
    market_data_report = fetch_market_data(run_date="{{ ds }}")

    dbt_stg_market_data = BashOperator(
        task_id="dbt_stg_market_data",
        bash_command=(
            f"cd {DBT_PROJECT_DIR} && "
            "dbt run --select stg_market_data "
            "--vars '{\"run_date\": \"{{ ds }}\"}'"
        ),
    )
    market_data_report >> dbt_stg_market_data

    # -- Branch 3: Security Master (snapshot → ingest → dbt staging) --------
    security_master_report = ingest_security_master(run_date="{{ ds }}")

    dbt_stg_security_master = BashOperator(
        task_id="dbt_stg_security_master",
        bash_command=(
            f"cd {DBT_PROJECT_DIR} && "
            "dbt run --select stg_security_master "
            "--vars '{\"run_date\": \"{{ ds }}\"}'"
        ),
    )
    security_master_report >> dbt_stg_security_master

    # -- Convergence: all staging models ready ------------------------------
    all_sources_ready = EmptyOperator(task_id="all_sources_ready")
    [dbt_stg_positions, dbt_stg_market_data, dbt_stg_security_master] >> all_sources_ready

    # -- Gold: fact table build ---------------------------------------------
    dbt_fct_daily_portfolio = BashOperator(
        task_id="dbt_fct_daily_portfolio",
        bash_command=(
            f"cd {DBT_PROJECT_DIR} && "
            "dbt run --select fct_daily_portfolio "
            "--vars '{\"run_date\": \"{{ ds }}\"}'"
        ),
    )
    all_sources_ready >> dbt_fct_daily_portfolio

    # -- Test: AUM circuit breaker ------------------------------------------
    dbt_test = BashOperator(
        task_id="dbt_test",
        bash_command=(
            f"cd {DBT_PROJECT_DIR} && "
            "dbt test --select fct_daily_portfolio "
            "--vars '{\"run_date\": \"{{ ds }}\"}'"
        ),
        sla=timedelta(hours=2),  # must finish by 8:00 AM (started at 6:00 AM)
    )
    dbt_fct_daily_portfolio >> dbt_test

    # -- Notification: aggregate quality reports ----------------------------
    notify = notify_complete(
        positions_report=positions_report,
        market_data_report=market_data_report,
        security_master_report=security_master_report,
    )
    dbt_test >> notify
