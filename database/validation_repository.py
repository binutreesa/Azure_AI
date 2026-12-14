"""Validation results store: PolicyTracker and PolicyFindings (BRD Appendix H).

The rows already have the Appendix H relational shape, so moving to SQL is a repository swap.
Until the tables exist, ``BlobValidationRepository`` writes them as JSON next to the batch's other
files: ``<ACCUFILE_WORKFLOW_CONTAINER>/<ACCUFILE_BATCH_FOLDER>/<correlation_id>/policy_findings.json``::

    {
      "correlation_id", "written_at",
      "policy_tracker":  [{policy_id, insured_name, lob, transaction_type, effective_date, expiry_date,
                           condition_flags, folder_path, status, severity, last_checked_utc,
                           rule_set_version, kb_version, run_id, notes}],
      "policy_findings": [{finding_id, policy_id, check_level, finding_text, resolved, run_id,
                           created_at, rule_id}]
    }

``run_id`` is the correlation id (Appendix H: "latest batch id"). Fields the workflow does not produce yet
(lob, transaction type, expiry date, condition flags, rule / KB versions) are ``null``.
"""

import json
from datetime import datetime, timezone

from src.accufile.domain.contracts.workflow_contracts import FileValidatorRequest
from src.accufile.telemetry.audit import correlation_blob_name, blob_target
from src.accufile.telemetry.logging import log_event

FINDINGS_FILE = "policy_findings.json"


def tracker_and_findings(request: FileValidatorRequest, checked_at: str) -> tuple[list[dict], list[dict]]:
    """PolicyTracker and PolicyFindings rows for the request's policies."""
    tracker, findings = [], []
    for index, policy in enumerate(request.policies):
        # Rows without a policy number (Level 1 required-fields fail) still need an id to link findings.
        policy_id = policy.policy_number or f"{request.correlation_id}:row_{index}"
        tracker.append({
            "policy_id": policy_id,
            "insured_name": policy.insured_name,
            "lob": None,
            "transaction_type": None,
            "effective_date": policy.effective_date,
            "expiry_date": None,
            "condition_flags": {},
            "folder_path": policy.folder_path,
            "status": policy.status.value if policy.status else None,
            "severity": policy.severity.value if policy.severity else None,
            "last_checked_utc": checked_at,
            "rule_set_version": None,
            "kb_version": None,
            "run_id": request.correlation_id,
            # Not in Appendix H: review notes (e.g. shared folder), needed for PASS_WITH_NOTES.
            "notes": policy.notes,
        })
        findings.extend(
            {
                "finding_id": len(findings) + number,  # SQL: identity column
                "policy_id": policy_id,
                "check_level": finding.level,
                "finding_text": finding.message,
                "resolved": False,
                "run_id": request.correlation_id,
                "created_at": checked_at,
                # Not in Appendix H: links the finding to the Rules table.
                "rule_id": finding.rule_id,
            }
            for number, finding in enumerate(policy.findings, start=1)
        )
    return tracker, findings


class BlobValidationRepository:
    """Writes the batch's PolicyTracker / PolicyFindings rows as one JSON file (until SQL is ready)."""

    def save(self, request: FileValidatorRequest) -> str:
        """Write the rows and return the blob name."""
        target = blob_target()
        if target is None:
            raise RuntimeError("Validation results storage is not configured.")
        service, container = target
        checked_at = datetime.now(timezone.utc).isoformat()
        tracker, findings = tracker_and_findings(request, checked_at)
        blob_name = correlation_blob_name(request.correlation_id, FINDINGS_FILE)
        service.upload_text(
            container_name=container,
            blob_name=blob_name,
            text=json.dumps(
                {"correlation_id": request.correlation_id, "written_at": checked_at, "policy_tracker": tracker, "policy_findings": findings},
                ensure_ascii=True,
            ),
            overwrite=True,
        )
        log_event(
            "validation results saved",
            output_data={"path": f"{container}/{blob_name}", "policies": len(tracker), "findings": len(findings)},
        )
        return blob_name


def make_validation_repository() -> BlobValidationRepository:
    """TODO: return the SQL repository (PolicyTracker / PolicyFindings tables) once it exists."""
    return BlobValidationRepository()

