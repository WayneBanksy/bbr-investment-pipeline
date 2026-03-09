"""Security Master Loader — Change Detection + SCD Type 2 Preparation.

No transport layer — the Airflow task queries Snowflake for current and
previous snapshots and passes them as ``list[dict]``.  This module handles
change detection, Pydantic validation with field-level validators, and
SCD Type 2 record preparation (close old version, open new version).

Completes the triptych: HTTP transport (market_data_client), filesystem
transport (portfolio_loader), in-memory snapshots (this file).
"""

from __future__ import annotations

import logging
import re
import uuid
from dataclasses import dataclass, field
from datetime import date, datetime, timedelta
from enum import Enum
from typing import Dict, FrozenSet, List, Optional, Tuple

from pydantic import BaseModel, field_validator

logger = logging.getLogger(__name__)

# -- Data contract constants -------------------------------------------------
MAX_CHANGE_RATE = 0.20  # >20 % of securities changed → likely bad snapshot
CUSIP_ALPHABET = "0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZ*@#"
ISIN_PATTERN = re.compile(r"^[A-Z]{2}[A-Z0-9]{9}\d$")

_BUSINESS_FIELDS: Tuple[str, ...] = (
    "security_name", "asset_class", "sector", "issuer",
    "currency", "country", "exchange", "cusip", "isin",
)


# -- Configuration -----------------------------------------------------------
@dataclass(frozen=True)
class SecurityMasterConfig:
    """Externalised config — injected by the Airflow task at runtime."""
    as_of_date: date = field(default_factory=date.today)
    known_security_ids: FrozenSet[str] = field(default_factory=frozenset)
    batch_id: str = field(default_factory=lambda: uuid.uuid4().hex[:12])


# -- Change classification ---------------------------------------------------
class ChangeType(Enum):
    """Classification for each security between two snapshots."""
    ADDED = "added"
    MODIFIED = "modified"
    DELETED = "deleted"
    UNCHANGED = "unchanged"


# -- Record model (Pydantic — validates external data we don't control) ------
class SecurityRecord(BaseModel):
    """Single security from the operations-maintained master.

    Field validators enforce CUSIP format (9 chars, valid alphabet) and
    ISIN format (ISO 6166 regex) directly on the model — catches manual
    transcription errors before they reach the warehouse.
    """
    # domain fields
    security_id: str
    security_name: str
    asset_class: str
    sector: str
    issuer: str
    currency: str = "USD"
    country: str = "US"
    exchange: Optional[str] = None
    cusip: Optional[str] = None
    isin: Optional[str] = None
    notional: Optional[float] = None
    # SCD fields — stamped by loader, not from source
    effective_from: Optional[date] = None
    effective_to: Optional[date] = None
    is_current: bool = True
    change_type: str = ChangeType.UNCHANGED.value
    # audit fields
    batch_id: str = ""
    loaded_at: Optional[datetime] = None
    source_snapshot_date: Optional[date] = None

    @field_validator("cusip")
    @classmethod
    def validate_cusip_format(cls, v: Optional[str]) -> Optional[str]:
        if v is None:
            return v
        if len(v) != 9 or not all(c in CUSIP_ALPHABET for c in v.upper()):
            raise ValueError(f"CUSIP must be 9 characters from valid alphabet, got '{v}'")
        return v.upper()

    @field_validator("isin")
    @classmethod
    def validate_isin_format(cls, v: Optional[str]) -> Optional[str]:
        if v is None:
            return v
        if not ISIN_PATTERN.match(v.upper()):
            raise ValueError(f"ISIN must match ISO 6166 pattern, got '{v}'")
        return v.upper()

    @field_validator("notional")
    @classmethod
    def validate_notional_non_negative(cls, v: Optional[float]) -> Optional[float]:
        if v is not None and v < 0:
            raise ValueError(f"Notional must not be negative, got {v}")
        return v


# -- Quality report (dataclass — internal output we construct ourselves) -----
@dataclass
class ChangeReport:
    """Gate check: should downstream SCD processing proceed?"""
    total_current: int
    total_previous: int
    added: int = 0
    modified: int = 0
    deleted: int = 0
    unchanged: int = 0
    failed_records: int = 0
    orphaned_securities: int = 0
    referential_integrity_gaps: int = 0
    cusip_check_digit_failures: int = 0
    batch_id: str = ""

    @property
    def change_rate(self) -> float:
        changed = self.added + self.modified + self.deleted
        return changed / max(self.total_previous, 1)

    @property
    def is_acceptable(self) -> bool:
        return (
            self.failed_records == 0
            and self.orphaned_securities == 0
            and self.change_rate <= MAX_CHANGE_RATE
        )

    def as_log_dict(self) -> dict:
        return {
            "batch_id": self.batch_id,
            "added": self.added, "modified": self.modified,
            "deleted": self.deleted, "unchanged": self.unchanged,
            "change_rate": round(self.change_rate, 4),
            "failed_records": self.failed_records,
            "orphaned_securities": self.orphaned_securities,
            "ref_integrity_gaps": self.referential_integrity_gaps,
            "cusip_check_digit_failures": self.cusip_check_digit_failures,
            "is_acceptable": self.is_acceptable,
        }


# -- Loader ------------------------------------------------------------------
class SecurityMasterLoader:
    """Detects changes, validates records, and prepares SCD Type 2 output.

    Accepts in-memory snapshots (current + previous) rather than handling
    transport — keeps orchestration concerns in Airflow, logic in Python.
    """

    def __init__(self, config: SecurityMasterConfig) -> None:
        self._config = config

    # -- public API ----------------------------------------------------------
    def process(
        self,
        current_snapshot: List[dict],
        previous_snapshot: List[dict],
    ) -> Tuple[List[SecurityRecord], ChangeReport]:
        """Parse, detect changes, prepare SCD records, and quality-check.

        Args:
            current_snapshot: Today's security master rows as dicts.
            previous_snapshot: Yesterday's security master rows as dicts.

        Returns:
            Tuple of (SCD-prepared records, change report).
        """
        current_records, current_failed = self._parse_records(current_snapshot)
        previous_records, prev_failed = self._parse_records(previous_snapshot)

        changes = self._detect_changes(current_records, previous_records)
        scd_records = self._prepare_scd_records(current_records, previous_records, changes)

        report = ChangeReport(
            total_current=len(current_snapshot),
            total_previous=len(previous_snapshot),
            added=sum(1 for v in changes.values() if v == ChangeType.ADDED),
            modified=sum(1 for v in changes.values() if v == ChangeType.MODIFIED),
            deleted=sum(1 for v in changes.values() if v == ChangeType.DELETED),
            unchanged=sum(1 for v in changes.values() if v == ChangeType.UNCHANGED),
            failed_records=current_failed + prev_failed,
            orphaned_securities=self._check_orphaned_securities(current_records),
            referential_integrity_gaps=self._check_referential_integrity(current_records),
            cusip_check_digit_failures=self._check_cusip_digits(current_records),
            batch_id=self._config.batch_id,
        )

        if report.referential_integrity_gaps > 0:
            logger.warning(
                "Referential integrity gaps — new securities may lag behind positions",
                extra={"gaps": report.referential_integrity_gaps, "batch_id": self._config.batch_id},
            )
        if report.cusip_check_digit_failures > 0:
            logger.warning(
                "CUSIP check digit failures — likely manual transcription errors",
                extra={"failures": report.cusip_check_digit_failures, "batch_id": self._config.batch_id},
            )
        logger.info("Change detection complete", extra=report.as_log_dict())
        return scd_records, report

    # -- internals -----------------------------------------------------------
    def _parse_records(self, raw_rows: List[dict]) -> Tuple[List[SecurityRecord], int]:
        """Validate each row via Pydantic and stamp audit metadata."""
        records: List[SecurityRecord] = []
        failed, now = 0, datetime.utcnow()
        for row in raw_rows:
            try:
                records.append(SecurityRecord(
                    **row, batch_id=self._config.batch_id,
                    loaded_at=now, source_snapshot_date=self._config.as_of_date,
                ))
            except Exception:
                failed += 1
                logger.warning("Record parse failure", extra={
                    "security_id": row.get("security_id", "UNKNOWN"),
                    "batch_id": self._config.batch_id,
                })
        return records, failed

    @staticmethod
    def _detect_changes(
        current: List[SecurityRecord],
        previous: List[SecurityRecord],
    ) -> Dict[str, ChangeType]:
        """Classify each security_id as ADDED, MODIFIED, DELETED, or UNCHANGED."""
        current_map = {r.security_id: r for r in current}
        previous_map = {r.security_id: r for r in previous}
        all_ids = set(current_map) | set(previous_map)

        changes: Dict[str, ChangeType] = {}
        for sid in all_ids:
            if sid not in previous_map:
                changes[sid] = ChangeType.ADDED
            elif sid not in current_map:
                changes[sid] = ChangeType.DELETED
            elif SecurityMasterLoader._has_meaningful_change(current_map[sid], previous_map[sid]):
                changes[sid] = ChangeType.MODIFIED
            else:
                changes[sid] = ChangeType.UNCHANGED
        return changes

    @staticmethod
    def _has_meaningful_change(current: SecurityRecord, previous: SecurityRecord) -> bool:
        """Compare business fields only — ignore audit/SCD metadata."""
        for fld in _BUSINESS_FIELDS:
            if getattr(current, fld) != getattr(previous, fld):
                return True
        return False

    def _prepare_scd_records(
        self,
        current: List[SecurityRecord],
        previous: List[SecurityRecord],
        changes: Dict[str, ChangeType],
    ) -> List[SecurityRecord]:
        """Stamp SCD metadata; MODIFIED securities produce two output rows."""
        current_map = {r.security_id: r for r in current}
        previous_map = {r.security_id: r for r in previous}
        as_of = self._config.as_of_date
        yesterday = as_of - timedelta(days=1)
        output: List[SecurityRecord] = []

        for sid, change in changes.items():
            if change == ChangeType.ADDED:
                output.append(current_map[sid].model_copy(update={
                    "effective_from": as_of, "effective_to": None,
                    "is_current": True, "change_type": ChangeType.ADDED.value,
                }))
            elif change == ChangeType.DELETED:
                output.append(previous_map[sid].model_copy(update={
                    "effective_to": yesterday,
                    "is_current": False, "change_type": ChangeType.DELETED.value,
                }))
            elif change == ChangeType.MODIFIED:
                # Close old version
                output.append(previous_map[sid].model_copy(update={
                    "effective_to": yesterday,
                    "is_current": False, "change_type": ChangeType.MODIFIED.value,
                }))
                # Open new version
                output.append(current_map[sid].model_copy(update={
                    "effective_from": as_of, "effective_to": None,
                    "is_current": True, "change_type": ChangeType.MODIFIED.value,
                }))
            # UNCHANGED — no SCD output needed, current record stays active

        return output

    @staticmethod
    def _check_orphaned_securities(records: List[SecurityRecord]) -> int:
        """Count active securities missing both CUSIP and ISIN."""
        return sum(1 for r in records if r.cusip is None and r.isin is None)

    def _check_referential_integrity(self, records: List[SecurityRecord]) -> int:
        """Count position security_ids not present in the master."""
        if not self._config.known_security_ids:
            return 0
        master_ids = {r.security_id for r in records}
        return len(self._config.known_security_ids - master_ids)

    @staticmethod
    def _cusip_check_digit(cusip: str) -> bool:
        """Validate CUSIP check digit via Luhn mod-10 double-add-double.

        The 9th character of a CUSIP is a computed check digit.
        Same algorithm CUSIP Global Services uses for validation.
        """
        if len(cusip) != 9:
            return False
        total = 0
        for i, char in enumerate(cusip[:8]):
            val = CUSIP_ALPHABET.index(char.upper())
            if i % 2 == 1:
                val *= 2
            total += val // 10 + val % 10
        expected = (10 - (total % 10)) % 10
        return str(expected) == cusip[8]

    def _check_cusip_digits(self, records: List[SecurityRecord]) -> int:
        """Count records with valid CUSIP format but incorrect check digit."""
        failures = 0
        for r in records:
            if r.cusip is not None and not self._cusip_check_digit(r.cusip):
                failures += 1
        return failures


# -- Entrypoint — demonstrates sector reclassification ----------------------
if __name__ == "__main__":
    # Six securities — Apple's sector changes, rest unchanged → 16.7 % change rate
    _base = [
        {"security_id": "AAPL", "security_name": "Apple Inc", "asset_class": "Equity",
         "sector": "Information Technology", "issuer": "Apple Inc",
         "cusip": "037833100", "isin": "US0378331005"},
        {"security_id": "MSFT", "security_name": "Microsoft Corp", "asset_class": "Equity",
         "sector": "Information Technology", "issuer": "Microsoft Corp",
         "cusip": "594918104", "isin": "US5949181045"},
        {"security_id": "GOOGL", "security_name": "Alphabet Inc", "asset_class": "Equity",
         "sector": "Communication Services", "issuer": "Alphabet Inc",
         "cusip": "02079K305", "isin": "US02079K3059"},
        {"security_id": "JPM", "security_name": "JPMorgan Chase", "asset_class": "Equity",
         "sector": "Financials", "issuer": "JPMorgan Chase & Co",
         "cusip": "46625H100", "isin": "US46625H1005"},
        {"security_id": "JNJ", "security_name": "Johnson & Johnson", "asset_class": "Equity",
         "sector": "Health Care", "issuer": "Johnson & Johnson",
         "cusip": "478160104", "isin": "US4781601046"},
        {"security_id": "XOM", "security_name": "Exxon Mobil Corp", "asset_class": "Equity",
         "sector": "Energy", "issuer": "Exxon Mobil Corporation",
         "cusip": "30231G102", "isin": "US30231G1022"},
    ]
    # Current snapshot: Apple reclassified from IT → Consumer Electronics
    _current = [
        {**s, "sector": "Consumer Electronics"} if s["security_id"] == "AAPL" else s
        for s in _base
    ]

    config = SecurityMasterConfig(
        known_security_ids=frozenset(s["security_id"] for s in _base),
    )
    loader = SecurityMasterLoader(config)
    records, report = loader.process(_current, _base)

    if not report.is_acceptable:
        raise SystemExit(f"Quality gate failed: {report.as_log_dict()}")
    print(f"Processed {len(records)} SCD records — quality gate passed")
