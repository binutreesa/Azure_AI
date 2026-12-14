"""Step 3 - delta detection: compare today's eligible policies with the prior snapshot and write the
delta file that file validation reads (``delta_path``)."""

from datetime import date

from src.accufile.domain.enums.constants import StepName
from src.accufile.domain.models.enums import DeltaStatus, PolicyStatus
from src.accufile.telemetry.logging import log_event
from src.accufile.telemetry.steps import monitored_step

# Tracker statuses that mean the policy still has open work.
_OPEN_STATUSES = frozenset({PolicyStatus.OPEN, PolicyStatus.IN_REVIEW})


def _text(value) -> str | None:
    """Comparable text for a value: dates as ISO text, the same form the snapshot stores them in."""
    if value is None:
        return None
    if isinstance(value, date):
        return value.isoformat()
    return str(value).strip()


@monitored_step(StepName.DELTA_DETECTION)
def delta_detection(batch: dict, screened: dict, repository) -> dict:
    """Compare the eligible policies with the prior snapshot and the tracker, then write the delta file (RA-04 to RA-07)."""
    prior_by_policy = {row["policy_number"]: row for row in repository.prior_snapshot(batch.get("business_date")) or []}
    trackers = repository.tracker_by_policy()
    current = {row.policy_id: row for row in screened["eligible"]}

    statuses: dict[str, str] = {}
    reasons: dict[str, list[str]] = {"peak_report_changed": [], "existing_open": []}
    to_validate, skipped = [], []
    for policy_id, row in current.items():
        previous = prior_by_policy.get(policy_id)
        attributes = row.tracked_attributes()
        if previous is None:
            status = DeltaStatus.NEW
        elif (
            _text(previous.get("product")) != _text(row.product)
            or any(_text(previous.get(name)) != _text(value) for name, value in attributes.items())
        ):
            status = DeltaStatus.CHANGED
        else:
            status = DeltaStatus.UNCHANGED
        statuses[policy_id] = status.value

        tracked = trackers.get(policy_id)
        if status != DeltaStatus.UNCHANGED:
            reason = "peak_report_changed"
        elif tracked is not None and tracked.status in _OPEN_STATUSES:
            reason = "existing_open"
        else:
            skipped.append(policy_id)
            continue
        reasons[reason].append(policy_id)
        to_validate.append(policy_id)

    # Policies in the prior snapshot but not in tonight's report: still open in the tracker, or closed.
    closed_policies = []
    for policy_id in sorted(prior_by_policy.keys() - current.keys()):
        tracked = trackers.get(policy_id)
        status = DeltaStatus.OPEN if tracked is not None and tracked.status in _OPEN_STATUSES else DeltaStatus.CLOSED
        statuses[policy_id] = status.value
        if status == DeltaStatus.CLOSED:
            closed_policies.append(policy_id)

    counts = {"in_scope": len(current), "excluded": len(screened["excluded"]), "to_validate": len(to_validate)}
    for status in (DeltaStatus.NEW, DeltaStatus.CHANGED, DeltaStatus.UNCHANGED, DeltaStatus.CLOSED, DeltaStatus.OPEN):
        counts[status.value.lower()] = sum(value == status.value for value in statuses.values())

    delta = [{"policy_number": policy_id, "delta_status": status} for policy_id, status in statuses.items()]
    log_event("delta detected", output_data=counts)
    return {
        **batch,
        "eligible": screened["eligible"],
        "statuses": statuses,
        "to_validate": to_validate,
        "delta": delta,
        # In memory only: persist_result writes it to storage for file validation.
        "delta_content": {
            "delta": delta,
            "to_validate": to_validate,
            "skipped": skipped,
            "reason": reasons,
            "closed_policies": closed_policies,
            "excluded": screened["excluded"],
            "counts": counts,
        },
    }
