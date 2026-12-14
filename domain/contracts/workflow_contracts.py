"""Workflow contracts shared by the producer and consumer paths."""

import re
import uuid
from datetime import datetime, timezone
from typing import Literal

from pydantic import BaseModel, ConfigDict, Field, field_validator

from src.accufile.domain.enums.constants import CORRELATION_ID_PATTERN, InsuredRootFolderMatch, WorkflowStatus
from src.accufile.domain.models.enums import PolicyStatus, Severity

# uuid5 namespace for correlation ids (fixed: the same DAG run always gives the same id).
_CORRELATION_NAMESPACE = uuid.UUID("5b1c6f0e-3d0a-4f7e-9a51-6a0d2f4c8e17")
# TODO: remove once the report analyst is complete - every producer run uses this test id, so all
#       files of every run (delta, findings, telemetry) go to this one folder.
TEST_CORRELATION_ID = "batch_20261130_1300_0000000012345678"


def validate_correlation_id(value: str) -> str:
    if not re.match(CORRELATION_ID_PATTERN, value or ""):
        raise ValueError(f"correlation_id '{value}' must be in format: batch_yyyymmdd_hhmm_<16 digits>")
    return value


def correlation_id_for_run(dag_id: str | None, run_id: str, run_start: datetime | None, requested: str | None = None) -> str:
    """Correlation id of a producer DAG run, fixed before any task of the run starts.

    ``requested`` (rerun of an existing correlation id) wins and is validated. Otherwise the id is
    derived from the run: ``batch_<run start, UTC yyyymmdd_hhmm>_<16 digits of uuid5(dag_id:run_id)>``,
    so every task, every retry and the run callbacks get the same id without XCom.
    """
    if requested is not None and str(requested).strip():
        return validate_correlation_id(str(requested).strip())
    if TEST_CORRELATION_ID:  # TODO: remove with TEST_CORRELATION_ID
        return TEST_CORRELATION_ID
    start = run_start or datetime.now(timezone.utc)
    if start.tzinfo is None:
        start = start.replace(tzinfo=timezone.utc)
    digits = uuid.uuid5(_CORRELATION_NAMESPACE, f"{dag_id}:{run_id}").int % 10**16
    return f"batch_{start.astimezone(timezone.utc):%Y%m%d_%H%M}_{digits:016d}"


class ReportAnalystRequest(BaseModel):
    run_id: str | None = Field(default=None)
    correlation_id: str
    run_params: dict | None = Field(default=None)

    @field_validator("correlation_id")
    @classmethod
    def check_correlation_id(cls, value: str) -> str:
        return validate_correlation_id(value)


class ReportAnalystResult(BaseModel):
    run_id: str | None = Field(default=None)
    correlation_id: str
    status: str = Field(default=WorkflowStatus.READY_FOR_VALIDATION.value)
    # ``<container>/<blob name>`` of the delta file; None when storage is not configured.
    delta_path: str | None = Field(default=None)


class DeltaFile(BaseModel):
    """Delta file of a report analyst run (``batch_runs/<correlation_id>/delta.json``), read by file validation.

    ``to_validate`` / ``skipped`` hold policy numbers; policy details come from the tracker.
    """

    model_config = ConfigDict(extra="ignore")

    correlation_id: str | None = Field(default=None)
    run_id: str | None = Field(default=None)
    business_date: str | None = Field(default=None)
    peak_report_name: str | None = Field(default=None)
    to_validate: list[str] = Field(default_factory=list)
    skipped: list[str] = Field(default_factory=list)
    # Why each to_validate policy was selected: peak_report_changed / folder_file_changed / existing_open.
    reason: dict[str, list[str]] = Field(default_factory=dict)
    closed_policies: list[str] = Field(default_factory=list)
    # Delta counts per status (BRD RA-08): in_scope, new, changed, unchanged, closed, open, to_validate, excluded.
    counts: dict[str, int] = Field(default_factory=dict)


class FolderFile(BaseModel):
    """A file found in an insured's underwriting folder (folder inventory)."""

    path: str  # full blob name
    relative_path: str  # under the insured folder, e.g. ``2025-2026/UW Docs/AcmeCorp_PA_QuoteLetter.pdf``
    size_bytes: int | None = Field(default=None)
    last_modified: str | None = Field(default=None)
    # Content MD5 (hex), or the ETag when no MD5 is stored: change indicator between runs.
    fingerprint: str | None = Field(default=None)


class ValidationFinding(BaseModel):
    rule_id: str  # BRD Appendix E, e.g. VAL-01
    level: int  # 1 folder, 2 structure, 3 document presence, 4 content
    message: str


class DocumentMatch(BaseModel):
    """A document selected by a presence rule for later content validation."""

    rule_id: str
    document_type: str
    path: str
    match_method: str
    confidence: float = Field(ge=0, le=1)


class ExtractedPage(BaseModel):
    page_number: int = Field(ge=1)
    text: str


class ExtractedDocument(BaseModel):
    document_type: str
    path: str
    pages: list[ExtractedPage]


class PolicyValidation(BaseModel):
    """Validation state of one policy, filled level by level by the file-validation steps."""

    # None only when the peak report row has no policy number (Level 1 required-fields fail).
    policy_number: str | None = Field(default=None)
    insured_name: str | None = Field(default=None)
    # Peak report ``Product Name``: selects the rules that apply to the policy.
    product: str | None = Field(default=None)
    effective_date: str | None = Field(default=None)
    folder_path: str | None = Field(default=None)
    # How the insured folder was found (exact, normalised, fuzzy or LLM); None when not found.
    match_method: InsuredRootFolderMatch | None = Field(default=None)
    inventory: list[FolderFile] = Field(default_factory=list)
    inventory_source: Literal["blob", "local"] = "blob"
    resolved_folders: dict[str, str] = Field(default_factory=dict)
    document_matches: list[DocumentMatch] = Field(default_factory=list)
    extracted_documents: list[ExtractedDocument] = Field(default_factory=list)
    findings: list[ValidationFinding] = Field(default_factory=list)
    notes: list[str] = Field(default_factory=list)
    review_required: bool = False
    status: PolicyStatus | None = None
    severity: Severity | None = None
    # First level that failed; later levels skip the policy. None while it passes.
    failed_level: int | None = Field(default=None)


class FileValidatorRequest(BaseModel):
    run_id: str | None = Field(default=None)
    correlation_id: str
    run_params: dict | None = Field(default=None)
    # Delta file written by the report analyst (policies to validate).
    delta_path: str | None = Field(default=None)
    # Filled by folder discovery, then carried between the file-validation steps.
    policies: list[PolicyValidation] = Field(default_factory=list)

    @field_validator("correlation_id")
    @classmethod
    def check_correlation_id(cls, value: str) -> str:
        return validate_correlation_id(value)


class FileValidatorResult(BaseModel):
    run_id: str | None = Field(default=None)
    correlation_id: str
    status: str = Field(default=WorkflowStatus.VALIDATION_COMPLETED.value)


def _correlation_id_from_params(params: dict) -> str | None:
    data = params.get("data") if isinstance(params.get("data"), dict) else {}
    return data.get("correlation_id") or params.get("correlation_id")


def report_analyst_request_from_params(params: dict | None, *, run_id: str | None = None) -> ReportAnalystRequest:
    """Build the report-analyst request from the DAG run params (the triggering event)."""
    params = params or {}
    return ReportAnalystRequest(run_id=run_id, correlation_id=_correlation_id_from_params(params), run_params=params)


def file_validator_request_from_report_analyst(
    report_analyst_result: ReportAnalystResult | dict,
    params: dict | None,
    *,
    run_id: str | None = None,
) -> FileValidatorRequest:
    """Build the file-validator request from the report-analyst result and the DAG run params."""
    result = ReportAnalystResult.model_validate(report_analyst_result)
    return FileValidatorRequest(
        run_id=result.run_id or run_id,
        correlation_id=result.correlation_id,
        run_params=params or {},
        delta_path=result.delta_path,
    )