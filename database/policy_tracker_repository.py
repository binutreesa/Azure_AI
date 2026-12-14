"""SQL repository for the PolicyTracker table (BRD Appendix H). Works with any SQLAlchemy URL, including Azure SQL."""

import csv
import json
from pathlib import Path

from sqlalchemy import text

from src.accufile.domain.models.enums import PolicyStatus, Severity
from src.accufile.domain.models.policy_tracker import PolicyTracker

_COLUMNS = (
    "policy_id", "insured_name", "product", "lob", "transaction_type", "effective_date", "expiry_date",
    "condition_flags", "folder_path", "status", "severity", "last_checked_utc",
    "rule_set_version", "kb_version", "run_id", "notes",
)
_COLUMN_LIST = ", ".join(_COLUMNS)
_VALUE_LIST = ", ".join(f":{column}" for column in _COLUMNS)

_DELETE_SQL = text("DELETE FROM PolicyTracker WHERE policy_id = :policy_id")
_INSERT_SQL = text(f"INSERT INTO PolicyTracker ({_COLUMN_LIST}) VALUES ({_VALUE_LIST})")
_SELECT_BY_ID_SQL = text(f"SELECT {_COLUMN_LIST} FROM PolicyTracker WHERE policy_id = :policy_id")
_SELECT_BY_RUN_SQL = text(f"SELECT {_COLUMN_LIST} FROM PolicyTracker WHERE run_id = :run_id")
_SELECT_ALL_SQL = text(f"SELECT {_COLUMN_LIST} FROM PolicyTracker")


def _to_row(policy: PolicyTracker) -> dict:
    row = policy.model_dump(mode="python")
    row["status"] = PolicyStatus(policy.status).value
    row["severity"] = Severity(policy.severity).value if policy.severity else None
    row["condition_flags"] = json.dumps(policy.condition_flags)
    return row


def _from_row(row) -> PolicyTracker:
    data = dict(row)
    data["condition_flags"] = json.loads(data["condition_flags"] or "{}")
    return PolicyTracker.model_validate(data)


class SqlPolicyTrackerRepository:
    def __init__(self, session_factory):
        self.session_factory = session_factory

    def upsert(self, policies: list[PolicyTracker]) -> None:
        """Replace each policy's tracker row in one transaction, so a failed batch leaves no partial rows."""
        with self.session_factory() as session, session.begin():
            for policy in policies:
                session.execute(_DELETE_SQL, {"policy_id": policy.policy_id})
                session.execute(_INSERT_SQL, _to_row(policy))

    def get(self, policy_id: str) -> PolicyTracker | None:
        with self.session_factory() as session:
            row = session.execute(_SELECT_BY_ID_SQL, {"policy_id": policy_id}).mappings().first()
        return _from_row(row) if row else None

    def list_by_run(self, run_id: str) -> list[PolicyTracker]:
        with self.session_factory() as session:
            rows = session.execute(_SELECT_BY_RUN_SQL, {"run_id": run_id}).mappings().all()
        return [_from_row(row) for row in rows]

    def list_all(self) -> list[PolicyTracker]:
        with self.session_factory() as session:
            rows = session.execute(_SELECT_ALL_SQL).mappings().all()
        return [_from_row(row) for row in rows]


class CsvPolicyTrackerRepository:
    """Temporary store until SQL is provisioned: the PolicyTracker rows in one CSV file."""

    def __init__(self, file_path: str | Path):
        self.file_path = Path(file_path)

    def _read_all(self) -> list[PolicyTracker]:
        if not self.file_path.exists():
            return []
        with self.file_path.open(newline="", encoding="utf-8") as handle:
            # CSV has no NULL, so empty cells mean None.
            return [_from_row({key: value or None for key, value in row.items()}) for row in csv.DictReader(handle)]

    def _write_all(self, policies: list[PolicyTracker]) -> None:
        self.file_path.parent.mkdir(parents=True, exist_ok=True)
        with self.file_path.open("w", newline="", encoding="utf-8") as handle:
            writer = csv.DictWriter(handle, fieldnames=_COLUMNS)
            writer.writeheader()
            for policy in policies:
                writer.writerow(_to_row(policy))

    def upsert(self, policies: list[PolicyTracker]) -> None:
        replacements = {policy.policy_id: policy for policy in policies}
        kept = [policy for policy in self._read_all() if policy.policy_id not in replacements]
        self._write_all([*kept, *replacements.values()])

    def get(self, policy_id: str) -> PolicyTracker | None:
        return next((policy for policy in self._read_all() if policy.policy_id == policy_id), None)

    def list_by_run(self, run_id: str) -> list[PolicyTracker]:
        return [policy for policy in self._read_all() if policy.run_id == run_id]

    def list_all(self) -> list[PolicyTracker]:
        return self._read_all()

