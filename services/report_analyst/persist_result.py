"""Step 5 - persist result: the only step that writes to storage. Saves the snapshot, updates the tracker,
writes the delta file for file validation, and marks the batch ready."""

import json
from datetime import datetime, timezone

from src.accufile.domain.enums.constants import StepName, WorkflowStatus
from src.accufile.domain.models.enums import DeltaStatus, PolicyStatus
from src.accufile.domain.models.policy_tracker import PolicyTracker
from src.accufile.telemetry.audit import blob_target, correlation_blob_name
from src.accufile.telemetry.logging import log_event
from src.accufile.telemetry.steps import monitored_step


def _write_delta_file(batch: dict) -> str | None:
    """Write the delta as JSON to ``<ACCUFILE_WORKFLOW_CONTAINER>/<ACCUFILE_BATCH_FOLDER>/<correlation_id>/delta.json``.

    Returns ``<container>/<blob name>``, or ``None`` when storage is not configured (local runs, tests).
    """
    target = blob_target()
    if target is None:
        return None
    service, container = target

    # Same folder as the run's EverPulse events, run metrics and findings: everything of a correlation id lives together.
    blob_name = correlation_blob_name(batch["correlation_id"], "delta.json")
    content = {
        "correlation_id": batch["correlation_id"],
        "run_id": batch.get("run_id"),
        "business_date": batch.get("business_date"),
        "peak_report_name": batch.get("peak_report_name"),
        **batch["delta_content"],
    }
    # Overwrite: a rerun of the correlation id replaces its delta file.
    service.upload_text(
        container_name=container,
        blob_name=blob_name,
        text=json.dumps(content, indent=2, default=str),
        overwrite=True,
    )
    return f"{container}/{blob_name}"


@monitored_step(StepName.PERSIST_RESULT)
def persist_result(batch: dict, repository) -> dict:
    eligible = batch.get("eligible", [])
    statuses = batch.get("statuses", {})
    run_id = batch.get("run_id")
    now = datetime.now(timezone.utc)

    # Snapshot of tonight's eligible policies: tomorrow's prior snapshot (RA-04 to RA-06).
    snapshot = [{"policy_number": row.policy_id, "product": row.product, **row.tracked_attributes()} for row in eligible]
    repository.save_snapshot(batch.get("business_date"), snapshot)

    # Tracker: new/changed policies become OPEN, and dropped policies with a tracker row become CLOSED (RA-07).
    trackers = repository.tracker_by_policy()
    updates = []
    for row in eligible:
        status = statuses.get(row.policy_id)
        if status in (DeltaStatus.NEW, DeltaStatus.CHANGED) or (status == DeltaStatus.UNCHANGED and row.policy_id not in trackers):
            updates.append(PolicyTracker(
                policy_id=row.policy_id,
                product=row.product,
                **row.tracked_attributes(),
                status=PolicyStatus.OPEN,
                run_id=run_id,
                last_checked_utc=now,
            ))
        elif status == DeltaStatus.UNCHANGED and row.policy_id in trackers:
            tracked = trackers[row.policy_id]
            details = {**row.tracked_attributes(), "product": row.product}
            if any(getattr(tracked, key) != value for key, value in details.items()):
                updates.append(tracked.model_copy(update=details))
    for policy_id, status in statuses.items():
        tracked = trackers.get(policy_id)
        if status == DeltaStatus.CLOSED and tracked is not None:
            updates.append(tracked.model_copy(update={"status": PolicyStatus.CLOSED, "run_id": run_id, "last_checked_utc": now}))
    if updates:
        repository.upsert_tracker(updates)

    # File validation reads the policies to validate from the delta file; its path goes to the caller via XCom.
    delta_path = _write_delta_file(batch)

    # TODO: make it idempotent per correlation_id: a rerun replaces the batch's rows instead of duplicating them.
    # TODO: when to_validate is empty, mark the batch COMPLETED so file validation can skip it.

    log_event(
        "report analyst result persisted",
        output_data={"snapshot": len(snapshot), "tracker_updates": len(updates), "to_validate": len(batch.get("to_validate", [])), "delta_path": delta_path},
    )
    return {**batch, "status": WorkflowStatus.READY_FOR_VALIDATION.value, "delta_path": delta_path}

