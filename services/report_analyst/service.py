"""
Report Analyst
==============
1. peak_ingestion    - download tonight's peak report and parse its rows (PeakReportRow list).
2. business_date     - business date from the report file name.
3. eligibility_check - keep policies whose number prefix is in scope; exclude duplicates (with reasons).
4. delta_detection   - compare eligible policies with the prior snapshot and the tracker (in memory):
                       NEW / CHANGED / UNCHANGED per policy; missing policies are CLOSED or OPEN.
5. persist_result    - the only storage write: save tonight's snapshot, update the tracker, write the
                       delta file for file validation, mark the batch READY_FOR_VALIDATION.

Rows and the delta are passed in memory between the steps (one process).
"""

from src.accufile.domain.contracts.workflow_contracts import ReportAnalystbatch, ReportAnalystResult

from .delta_detection import delta_detection
from .eligibility_check import eligibility_check
from .peak_ingestion import business_date, peak_ingestion
from .persist_result import persist_result


def run_report_analyst(request: ReportAnalystbatch, repository) -> dict:

    """Run the report analyst steps in order and return a small summary for the next task."""
    batch = request.model_dump(mode="python")

    # 1. Tonight's peak report -> its file name, parsed rows and rejected rows.
    peak = peak_ingestion(batch)
    batch = {**batch, "peak_report_name": peak["file_name"], 
             "business_date": business_date(peak["file_name"])}

    # 2. Peak rows -> eligible policies and the excluded ones with a reason.
    compared = eligibility_check(batch, peak)

    # 3. Eligible policies vs the prior snapshot and the tracker -> delta and the to_validate list.
    delta = delta_detection(batch, compared, repository)

    # 4. Snapshot and tracker saved, batch READY_FOR_VALIDATION.
    persisted = persist_result(batch, delta, repository)

    # Handoff to file validation: Airflow runs it next and passes this summary via XCom.
    return ReportAnalystResult(
        correlation_id=persisted["correlation_id"],
        run_id=persisted.get("run_id"),
        status=persisted["status"],
        delta_path=persisted.get("delta_path"),
    ).model_dump(mode="python")
