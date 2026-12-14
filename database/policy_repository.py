"""Policy repositories for the report analyst and file-validation tasks.

Snapshots live in blob storage (``<ACCUFILE_WORKFLOW_CONTAINER>/snapshots/<yyyy-mm-dd>/snapshot.json``).
The PolicyTracker uses a local SQLite database for testing until Azure SQL is provisioned.
"""

import json
from pathlib import Path

from sqlalchemy import text

from src.accufile.database.policy_tracker_repository import SqlPolicyTrackerRepository
from src.accufile.database.sql_client import make_session_factory
from src.accufile.telemetry.audit import blob_target

SNAPSHOT_FOLDER = "snapshots"
SNAPSHOT_FILE = "snapshot.json"


class PolicySnapshotStore:
    """Daily snapshot of the eligible policies, one JSON file per business date."""

    def __init__(self, blob_service, container_name: str):
        self.blob_service = blob_service
        self.container_name = container_name

    def _blob_name(self, business_date: str) -> str:
        return f"{SNAPSHOT_FOLDER}/{business_date}/{SNAPSHOT_FILE}"

    def prior(self, business_date: str) -> list[dict]:
        """Policies of the latest snapshot dated before ``business_date`` (empty when there is none)."""
        dates = [name for name in self.blob_service.list_folders(container_name=self.container_name, folder_name=SNAPSHOT_FOLDER) if name < business_date]
        if not dates:
            return []
        text = self.blob_service.download_text(container_name=self.container_name, blob_name=self._blob_name(max(dates)))
        return json.loads(text).get("policies", []) if text else []

    def save(self, business_date: str, policies: list[dict]) -> None:
        content = {"business_date": business_date, "policies": policies}
        self.blob_service.upload_text(
            container_name=self.container_name,
            blob_name=self._blob_name(business_date),
            text=json.dumps(content, indent=2, default=str),
            overwrite=True,
        )


class PolicyRepository:
    """Snapshots (blob) and PolicyTracker rows (tracker store) behind one interface."""

    def __init__(self, snapshots: PolicySnapshotStore, tracker):
        self.snapshots = snapshots
        self.tracker = tracker

    def completed_run(self, run_id):
        # TODO: return the stored result when run_id already completed, to prevent duplicate processing.
        return None

    def prior_snapshot(self, business_date: str) -> list[dict]:
        return self.snapshots.prior(business_date)

    def save_snapshot(self, business_date: str, policies: list[dict]) -> None:
        self.snapshots.save(business_date, policies)

    def tracker_by_policy(self) -> dict:
        return {policy.policy_id: policy for policy in self.tracker.list_all()}

    def upsert_tracker(self, policies: list) -> None:
        self.tracker.upsert(policies)


def make_policy_repository() -> PolicyRepository:
    """Use a local SQLite tracker for testing; separate workers need a shared database."""
    target = blob_target()
    if target is None:
        raise RuntimeError("Snapshot storage is not configured: set AZURE_STORAGE_URL and ACCUFILE_WORKFLOW_CONTAINER")
    service, container = target
    path = Path(__file__).resolve().parent / "policy_tracker.sqlite3"
    engine, session_factory = make_session_factory(f"sqlite:///{path.as_posix()}")
    with engine.begin() as connection:
        connection.execute(text("""
            CREATE TABLE IF NOT EXISTS PolicyTracker (
                policy_id TEXT PRIMARY KEY, insured_name TEXT, product TEXT, lob TEXT,
                transaction_type TEXT, effective_date DATE, expiry_date DATE, condition_flags TEXT,
                folder_path TEXT, status TEXT NOT NULL, severity TEXT, last_checked_utc DATETIME,
                rule_set_version TEXT, kb_version TEXT, run_id TEXT, notes TEXT
            )
        """))
    tracker = SqlPolicyTrackerRepository(session_factory)
    return PolicyRepository(PolicySnapshotStore(service, container), tracker)
