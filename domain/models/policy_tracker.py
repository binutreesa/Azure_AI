from datetime import date, datetime
from typing import Any

from pydantic import BaseModel, Field

from src.accufile.domain.models.enums import PolicyStatus, Severity


class PolicyTracker(BaseModel):
    """One policy's validation result (BRD Appendix H, PolicyTracker table)."""

    policy_id: str
    insured_name: str | None = None
    product: str | None = None
    lob: str | None = None
    transaction_type: str | None = None
    effective_date: date | None = None
    expiry_date: date | None = None
    condition_flags: dict[str, Any] = Field(default_factory=dict)
    folder_path: str | None = None
    status: PolicyStatus
    severity: Severity | None = None
    last_checked_utc: datetime | None = None
    rule_set_version: str | None = None
    kb_version: str | None = None
    run_id: str | None = None
    notes: str | None = None
