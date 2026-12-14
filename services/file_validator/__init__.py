"""File validator stage: validates each policy selected by the report analyst (BRD section 3).

Runs as its own Airflow task. ``service.run_file_validator`` runs the steps one after another;
each step calls one module per level:

1. ``folder_discovery``     - Level 1: insured underwriting folder + folder inventory (VAL-01)
2. ``structure_validation`` - Level 2: year/term folder with UW Docs and Policy subfolders (VAL-02)
3. ``document_validation``  - Level 3: required document presence and identification (VAL-03..06, VAL-10)
4. ``content_validation``   - Level 4: Policy Document content checks (VAL-07..09)
5. ``severity_scoring``     - outcome and severity per policy (BRD 3.5, Appendix G)

The policies to validate come from the report analyst's delta file (``delta_path``).
"""
