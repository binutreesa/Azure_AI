"""Report analyst stage: compares today's peak report with the prior snapshot and persists the result.

Runs as its own Airflow task: it is deterministic data work.
One module per step, called one after another by ``service.run_report_analyst`` (each step
works on the previous step's output):

1. ``peak_ingestion``   - download today's peak report and parse its rows (PeakReportRow list)
2. ``eligibility_check`` - keep the policies in scope (prefix rule, duplicates excluded)
3. ``delta_detection``  - compare with the prior snapshot and the tracker: NEW / CHANGED / UNCHANGED,
                          CLOSED / OPEN for policies no longer in the report; write the delta file
                          for file validation (``delta_path``)
4. ``persist_result``   - save the snapshot, update the tracker, and mark the batch READY_FOR_VALIDATION

Steps pass typed objects in memory (``peak`` / ``screened`` / ``batch`` dicts), and each step is
logged/traced by ``@monitored_step``. Only the delta file goes to storage. Only a small summary goes to
the file-validation task via Airflow XCom (``correlation_id``, ``status``, ``delta_path``), never policy data.
"""
