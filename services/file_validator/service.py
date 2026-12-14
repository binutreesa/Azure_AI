"""File validator: runs the validation levels one after another for the report analyst's policies.

Each step receives and returns the ``batch`` dict (a ``FileValidatorRequest`` dump), so
``@monitored_step`` logs it with the batch's ``correlation_id`` / ``run_id``.
"""

from datetime import datetime, timezone

from src.accufile.database.validation_repository import make_validation_repository
from src.accufile.domain.contracts.workflow_contracts import FileValidatorRequest, FileValidatorResult
from src.accufile.domain.enums.constants import StepName, WorkflowStatus
from src.accufile.domain.models.rule import RuleSet
from src.accufile.integrations.rules_repository import load_rules
from src.accufile.telemetry.steps import monitored_step

from .folder_discovery import discover_folders
from .document_validation import validate_document_presence
from .content_validation import extract_content
from .field_validation import validate_fields
from .severity_scoring import score
from .structure_validation import validate_structure


@monitored_step(StepName.FOLDER_DISCOVERY)
def folder_discovery(batch: dict, rules: RuleSet, repository) -> dict | None:
    # Level 1: insured underwriting folder + folder inventory per policy in the delta file.
    discovered = discover_folders(FileValidatorRequest.model_validate(batch), rules, repository)
    return None if discovered is None else discovered.model_dump(mode="python")


@monitored_step(StepName.STRUCTURE_VALIDATION)
def structure_validation(batch: dict, rules: RuleSet) -> dict:
    return validate_structure(FileValidatorRequest.model_validate(batch), rules).model_dump(mode="python")


@monitored_step(StepName.DOCUMENT_PRESENCE)
def document_presence(batch: dict, rules: RuleSet) -> dict:
    return validate_document_presence(FileValidatorRequest.model_validate(batch), rules).model_dump(mode="python")


@monitored_step(StepName.CONTENT_VALIDATION)
def content_validation(batch: dict, rules: RuleSet) -> dict:
    request = extract_content(FileValidatorRequest.model_validate(batch), rules)
    return validate_fields(request, rules).model_dump(mode="python")


@monitored_step(StepName.SEVERITY_SCORING)
def severity_scoring(batch: dict, rules: RuleSet, repository) -> dict:
    request = score(FileValidatorRequest.model_validate(batch), rules)
    trackers = repository.tracker_by_policy()
    now = datetime.now(timezone.utc)
    updates = []
    for policy in request.policies:
        tracked = trackers.get(policy.policy_number)
        if tracked is None:
            raise ValueError(f"Policy '{policy.policy_number}' not found in policy tracker")
        updates.append(tracked.model_copy(update={
            "folder_path": policy.folder_path,
            "status": policy.status,
            "severity": policy.severity,
            "last_checked_utc": now,
            "run_id": request.correlation_id,
            "notes": "\n".join(dict.fromkeys(filter(None, [tracked.notes, *policy.notes]))) or None,
        }))
    make_validation_repository().save(request)
    repository.upsert_tracker(updates)
    return FileValidatorResult(run_id=request.run_id, correlation_id=request.correlation_id).model_dump(mode="python")


def run_file_validator(request: FileValidatorRequest, repository) -> dict:
    """Run the validation steps in order and return the task result."""
    completed = repository.completed_run(request.correlation_id)  # idempotency
    if completed is not None:
        return completed

    # Rules are loaded once per run and passed in memory; each step filters the ones it needs.
    rules = load_rules()
    batch = folder_discovery(request.model_dump(mode="python"), rules, repository)
    if batch is None:
        # Nothing to validate against (no delta file / no policies): stop here.
        return FileValidatorResult(run_id=request.run_id, correlation_id=request.correlation_id, status=WorkflowStatus.VALIDATION_SKIPPED.value).model_dump(mode="python")

    batch = structure_validation(batch, rules)
    batch = document_presence(batch, rules)
    batch = content_validation(batch, rules)
    return severity_scoring(batch, rules, repository)