"""Step 2 - eligibility check: keep only the policies in scope for validation (BRD RA-02)."""

from src.accufile.domain.enums.constants import ELIGIBLE_POLICY_PREFIXES, StepName
from src.accufile.domain.models.peak_report import duplicate_policy_ids
from src.accufile.telemetry.logging import log_event
from src.accufile.telemetry.steps import monitored_step


@monitored_step(StepName.ELIGIBILITY_CHECK)
def eligibility_check(batch: dict, peak: dict) -> dict:
    """Split the peak rows into ``eligible`` (PeakReportRow list) and ``excluded`` (dicts with a reason)."""
    rows = peak["rows"]
    # A policy number that appears twice cannot be validated reliably, so every copy is excluded (BRD OQ-06).
    duplicates = set(duplicate_policy_ids(rows))

    eligible, excluded = [], [{"row": item["row"], "policy_number": item["policy_number"], "reason": f"invalid row: {item['reason']}"} for item in peak["rejected"]]
    for row in rows:
        reasons = []
        if row.policy_id in duplicates:
            reasons.append("duplicate policy number in the report")
        if not row.policy_id.startswith(ELIGIBLE_POLICY_PREFIXES):
            reasons.append(f"prefix {row.policy_id[:4]} not in scope")
        if reasons:
            excluded.append({"policy_number": row.policy_id, "reason": "; ".join(reasons)})
        else:
            eligible.append(row)

    # TODO: apply the remaining RA-03 filters (NB/renewal, segment, booking status, international) once confirmed.

    log_event("eligibility checked", output_data={"eligible": len(eligible), "excluded": len(excluded)})
    return {"eligible": eligible, "excluded": excluded}
