"""Portfolio Positions Loader — Acquire + Validate stage.

Reads daily extracts from a shared filesystem, validates rows via Pydantic,
and runs business-rule checks (row-count bounds, mv reconciliation, date
ordering) before producing a quality report for the Airflow gate.

No context manager — unlike MarketDataClient there is no long-lived resource.
Corrections handled via ``is_correction`` config flag, not a separate code path.
"""

from __future__ import annotations

import csv
import hashlib
import logging
import uuid
from dataclasses import dataclass, field
from datetime import date, datetime
from pathlib import Path

from pydantic import BaseModel

logger = logging.getLogger(__name__)

# -- Data contract constants -------------------------------------------------
ROW_COUNT_MIN = 1_000
ROW_COUNT_MAX = 500_000
MV_TOLERANCE = 0.01  # 1 % relative tolerance for qty × price vs market_value

EXPECTED_COLUMNS: frozenset[str] = frozenset({
    "account_id", "security_id", "quantity", "market_value", "price",
    "currency", "as_of_date", "trade_date", "settlement_date",
})


# -- Configuration -----------------------------------------------------------
@dataclass(frozen=True)
class PortfolioConfig:
    """Externalised config — injected by the Airflow task at runtime."""
    extract_dir: Path
    file_date: date = field(default_factory=date.today)
    is_correction: bool = False
    batch_id: str = field(default_factory=lambda: uuid.uuid4().hex[:12])


# -- Record model (Pydantic — validates external data we don't control) ------
class PositionRecord(BaseModel):
    """Single position row from the daily extract."""
    account_id: str                        # required per data contract
    security_id: str                       # required
    quantity: float                        # required
    as_of_date: date                       # required
    market_value: float | None = None      # nullable — may be absent pre-pricing
    price: float | None = None
    currency: str = "USD"
    trade_date: date | None = None
    settlement_date: date | None = None
    batch_id: str = ""                     # audit — stamped by loader
    is_correction: bool = False            # audit
    loaded_at: datetime | None = None      # audit


# -- Quality report (dataclass — internal output we construct ourselves) -----
@dataclass
class QualityReport:
    """Gate check: should downstream processing proceed?"""
    file_hash: str
    file_name: str
    total_rows: int
    failed_rows: int
    mv_mismatch_count: int          # warning only — mv can differ from qty*price
    date_order_violations: int      # blocking — trade <= settle <= as_of
    schema_drift: dict = field(default_factory=dict)
    batch_id: str = ""

    @property
    def is_acceptable(self) -> bool:
        return (
            ROW_COUNT_MIN <= self.total_rows <= ROW_COUNT_MAX
            and not self.schema_drift.get("has_breaking_change", False)
            and self.failed_rows == 0
            and self.date_order_violations == 0
        )

    def as_log_dict(self) -> dict:
        return {
            "batch_id": self.batch_id, "file": self.file_name,
            "total_rows": self.total_rows, "failed_rows": self.failed_rows,
            "mv_mismatches": self.mv_mismatch_count,
            "date_violations": self.date_order_violations,
            "is_acceptable": self.is_acceptable,
        }


# -- Loader ------------------------------------------------------------------
class PortfolioLoader:
    """Reads, validates, and quality-checks daily position extracts."""

    def __init__(self, config: PortfolioConfig) -> None:
        self._config = config

    # -- public API ----------------------------------------------------------
    def load(self) -> tuple[list[PositionRecord], QualityReport]:
        """Read extract, validate rows, run business-rule checks.

        Raises FileNotFoundError if no matching extract file exists.
        """
        filepath = self._resolve_file()
        file_hash = self._compute_hash(filepath)
        headers, raw_rows = self._read_csv(filepath)
        drift = self._detect_schema_drift(headers)
        records, failed = self._parse_rows(raw_rows)

        report = QualityReport(
            file_hash=file_hash, file_name=filepath.name,
            total_rows=len(raw_rows), failed_rows=failed,
            mv_mismatch_count=self._check_mv_reconciliation(records),
            date_order_violations=self._check_date_ordering(records),
            schema_drift=drift, batch_id=self._config.batch_id,
        )
        logger.info("Quality check complete", extra=report.as_log_dict())
        return records, report

    # -- internals -----------------------------------------------------------
    def _resolve_file(self) -> Path:
        """Glob ``positions_YYYYMMDD*.csv`` — last sorted match wins."""
        pattern = f"positions_{self._config.file_date:%Y%m%d}*.csv"
        matches = sorted(self._config.extract_dir.glob(pattern))
        if not matches:
            raise FileNotFoundError(f"No file matching '{pattern}' in {self._config.extract_dir}")
        logger.info("Resolved extract", extra={"file": matches[-1].name, "candidates": len(matches)})
        return matches[-1]

    @staticmethod
    def _compute_hash(filepath: Path) -> str:
        """SHA-256 hash for duplicate file detection."""
        h = hashlib.sha256()
        with open(filepath, "rb") as f:
            for chunk in iter(lambda: f.read(8192), b""):
                h.update(chunk)
        return h.hexdigest()

    @staticmethod
    def _read_csv(filepath: Path) -> tuple[list[str], list[dict[str, str]]]:
        """Return (headers, rows-as-dicts) from a CSV file."""
        with open(filepath, newline="", encoding="utf-8") as f:
            reader = csv.DictReader(f)
            return list(reader.fieldnames or []), list(reader)

    @staticmethod
    def _detect_schema_drift(current_columns: list[str]) -> dict:
        """Compare CSV headers against data contract via set operations."""
        current = set(current_columns)
        added, removed = current - EXPECTED_COLUMNS, EXPECTED_COLUMNS - current
        drift = {
            "added_columns": sorted(added), "removed_columns": sorted(removed),
            "has_breaking_change": len(removed) > 0, "has_additive_change": len(added) > 0,
        }
        if drift["has_breaking_change"]:
            logger.error("Breaking schema drift", extra={"removed": drift["removed_columns"]})
        elif drift["has_additive_change"]:
            logger.warning("Additive schema drift", extra={"added": drift["added_columns"]})
        return drift

    def _parse_rows(self, raw_rows: list[dict[str, str]]) -> tuple[list[PositionRecord], int]:
        """Validate each row via Pydantic and stamp audit metadata."""
        records: list[PositionRecord] = []
        failed, now = 0, datetime.utcnow()
        for i, row in enumerate(raw_rows, start=2):  # row 1 = header
            try:
                cleaned = {k: (v if v != "" else None) for k, v in row.items() if k in EXPECTED_COLUMNS}
                records.append(PositionRecord(
                    **cleaned, batch_id=self._config.batch_id,
                    is_correction=self._config.is_correction, loaded_at=now,
                ))
            except Exception:
                failed += 1
                logger.warning("Row parse failure", extra={"row": i, "batch_id": self._config.batch_id})
        return records, failed

    @staticmethod
    def _check_mv_reconciliation(records: list[PositionRecord]) -> int:
        """Count rows where market_value deviates from qty * price (warning only)."""
        mismatches = 0
        for r in records:
            if r.market_value is None or r.price is None:
                continue
            expected = r.quantity * r.price
            if expected != 0 and abs(r.market_value - expected) / abs(expected) > MV_TOLERANCE:
                mismatches += 1
        return mismatches

    @staticmethod
    def _check_date_ordering(records: list[PositionRecord]) -> int:
        """Verify trade_date <= settlement_date <= as_of_date."""
        violations = 0
        for r in records:
            if r.trade_date and r.settlement_date and r.trade_date > r.settlement_date:
                violations += 1
            elif r.settlement_date and r.settlement_date > r.as_of_date:
                violations += 1
        return violations


# -- Entrypoint — mirrors Airflow PythonOperator call pattern ----------------
if __name__ == "__main__":
    config = PortfolioConfig(extract_dir=Path("/data/extracts/positions"))
    loader = PortfolioLoader(config)
    positions, report = loader.load()

    if not report.is_acceptable:
        raise SystemExit(f"Quality gate failed: {report.as_log_dict()}")
    print(f"Loaded {len(positions)} positions — quality gate passed")
