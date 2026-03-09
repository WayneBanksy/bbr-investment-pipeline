"""Market Data API Client — Acquire + Validate stage.

Fetches end-of-day quotes from a vendor API with retry logic,
validates response shape via Pydantic, and produces a quality
report the calling Airflow task uses to gate downstream loads.
"""

from __future__ import annotations

import logging
import os
import time
import uuid
from dataclasses import dataclass, field
from datetime import date

import httpx
from pydantic import BaseModel
from tenacity import (
    retry,
    retry_if_exception_type,
    stop_after_attempt,
    wait_exponential,
)

logger = logging.getLogger(__name__)

NULL_PRICE_THRESHOLD = 0.01  # fail if >1% of quotes lack a close price
MAX_RETRIES = 3
BACKOFF_BASE_SECONDS = 2
BACKOFF_MAX_SECONDS = 30


# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------
@dataclass(frozen=True)
class MarketDataConfig:
    """Externalised config — no hardcoded URLs or credentials."""
    # prefer fail fast pattern (e.g. os.environ[])
    base_url: str = field(default_factory=lambda: os.environ["MARKET_DATA_BASE_URL"])
    api_key: str = field(default_factory=lambda: os.environ["MARKET_DATA_API_KEY"])
    timeout_seconds: int = 30
    batch_id: str = field(default_factory=lambda: uuid.uuid4().hex[:12])


# ---------------------------------------------------------------------------
# API response models (Pydantic — validates external data we don't control)
# ---------------------------------------------------------------------------
class Quote(BaseModel):
    """Single security quote from the vendor API."""

    symbol: str
    as_of_date: date
    close_price: float | None = None  # vendor may not have a quote
    volume: int | None = None
    source: str = "vendor"


class QuotesResponse(BaseModel):
    """Top-level API response envelope."""

    quotes: list[Quote]
    request_id: str | None = None


# ---------------------------------------------------------------------------
# Quality report (dataclass — internal output we construct ourselves)
# ---------------------------------------------------------------------------
@dataclass
class QualityReport:
    """Gate check: should downstream processing proceed?"""

    total_quotes: int
    null_price_count: int
    stale_quote_count: int  # quotes with as_of_date != requested date
    duplicate_symbols: list[str]
    batch_id: str

    @property
    def null_price_rate(self) -> float:
        return self.null_price_count / max(self.total_quotes, 1)

    @property
    def is_acceptable(self) -> bool:
        return (
            self.null_price_rate <= NULL_PRICE_THRESHOLD
            and self.stale_quote_count == 0
            and not self.duplicate_symbols
        )

    def as_log_dict(self) -> dict:
        return {
            "batch_id": self.batch_id,
            "total_quotes": self.total_quotes,
            "null_price_count": self.null_price_count,
            "null_price_rate": round(self.null_price_rate, 4),
            "stale_quote_count": self.stale_quote_count,
            "duplicate_symbols": self.duplicate_symbols,
            "is_acceptable": self.is_acceptable,
        }


# ---------------------------------------------------------------------------
# Client
# ---------------------------------------------------------------------------
class MarketDataClient:
    """Fetches and validates market quotes from the vendor API.

    Use as a context manager so the underlying connection pool is
    released cleanly — matches the httpx.Client lifecycle pattern.
    """

    def __init__(self, config: MarketDataConfig) -> None:
        self._config = config
        self._client = httpx.Client(
            base_url=config.base_url,
            headers={"Authorization": f"Bearer {config.api_key}"},
            timeout=config.timeout_seconds,
        )

    # -- context manager -----------------------------------------------------
    def __enter__(self) -> MarketDataClient:
        return self

    def __exit__(self, *exc) -> None:
        self._client.close()

    # -- public API ----------------------------------------------------------
    @retry(
        retry=retry_if_exception_type(httpx.HTTPStatusError),
        stop=stop_after_attempt(MAX_RETRIES),
        wait=wait_exponential(multiplier=BACKOFF_BASE_SECONDS, max=BACKOFF_MAX_SECONDS),
        reraise=True,
    )
    def fetch_quotes(self, symbols: list[str], as_of: date) -> tuple[list[Quote], QualityReport]:
        """Fetch end-of-day quotes and return data + quality assessment.

        Args:
            symbols: Ticker symbols to retrieve.
            as_of: Valuation date for the quotes.

        Returns:
            Tuple of (validated quotes, quality report).

        Raises:
            httpx.HTTPStatusError: After retries exhausted (5xx) or
                on non-retryable status (400/401/403).
        """
        logger.info(
            "Requesting quotes",
            extra={"batch_id": self._config.batch_id, "symbol_count": len(symbols), "as_of": str(as_of)},
        )

        response = self._client.get("/v1/quotes", params={"symbols": ",".join(symbols), "date": str(as_of)})

        # Respect vendor rate limits before raising
        if response.status_code == 429:
            retry_after = int(response.headers.get("Retry-After", BACKOFF_BASE_SECONDS))
            logger.warning("Rate limited — sleeping %ds", retry_after, extra={"batch_id": self._config.batch_id})
            time.sleep(retry_after)

        response.raise_for_status()

        data = QuotesResponse.model_validate(response.json())
        report = self._build_quality_report(data.quotes, expected_date=as_of)

        if report.stale_quote_count > 0:
            logger.warning(
                "Stale quotes detected — vendor returned dates != requested",
                extra={"stale_count": report.stale_quote_count, "batch_id": self._config.batch_id},
            )
        logger.info("Quality check complete", extra=report.as_log_dict())
        return data.quotes, report

    # -- internals -----------------------------------------------------------
    def _build_quality_report(self, quotes: list[Quote], expected_date: date) -> QualityReport:
        seen: dict[str, int] = {}
        for q in quotes:
            seen[q.symbol] = seen.get(q.symbol, 0) + 1

        return QualityReport(
            total_quotes=len(quotes),
            null_price_count=sum(1 for q in quotes if q.close_price is None),
            stale_quote_count=sum(1 for q in quotes if q.as_of_date != expected_date),
            duplicate_symbols=[s for s, c in seen.items() if c > 1],
            batch_id=self._config.batch_id,
        )


# ---------------------------------------------------------------------------
# Entrypoint — mirrors how an Airflow PythonOperator would call this
# ---------------------------------------------------------------------------
if __name__ == "__main__":
    config = MarketDataConfig()
    with MarketDataClient(config) as client:
        quotes, report = client.fetch_quotes(symbols=["AAPL", "MSFT", "GOOGL"], as_of=date.today())
        if not report.is_acceptable:
            raise SystemExit(f"Quality gate failed: {report.as_log_dict()}")
        print(f"Fetched {report.total_quotes} quotes — quality gate passed")
