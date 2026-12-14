"""Step 1 - peak ingestion: load today's peak report into a snapshot of policy rows."""

from datetime import datetime, timezone
from io import BytesIO
from typing import Any, Iterable, Sequence

from openpyxl import load_workbook
from pydantic import ValidationError

from src.accufile.config.loader import get_env_variable
from src.accufile.domain.enums.constants import PeakReport, StepName
from src.accufile.domain.models.peak_report import OPTIONAL_COLUMNS, REQUIRED_COLUMNS, PeakReportRow
from src.accufile.integrations.blob_client import BlobService
from src.accufile.telemetry.logging import log_event
from src.accufile.telemetry.steps import monitored_step


def _normalise_header(header: str) -> str:
    return " ".join(str(header).split()).lower()


def missing_columns(headers: Iterable[str]) -> list[str]:
    """Required columns not found in the sheet header row (case and extra spaces are ignored)."""
    present = {_normalise_header(header) for header in headers if header is not None}
    return [column for column in REQUIRED_COLUMNS if _normalise_header(column) not in present]


def _clean(value: Any) -> Any:
    if isinstance(value, str):
        return value.strip() or None
    return value


def parse_rows(headers: Sequence[Any], rows: Iterable[Sequence[Any]]) -> tuple[list[PeakReportRow], list[dict]]:
    """Validated rows of a peak report sheet, and the rejected ones with their sheet row number and reason.

    Raises ``ValueError`` when a required column is missing. Blank rows are skipped.
    """
    header_list = list(headers)
    missing = missing_columns(header_list)
    if missing:
        raise ValueError(f"peak report layout changed, missing columns: {', '.join(missing)}")
    positions = {_normalise_header(header): index for index, header in enumerate(header_list) if header is not None}

    parsed: list[PeakReportRow] = []
    rejected: list[dict] = []
    for sheet_row, values in enumerate(rows, start=2):  # row 1 is the header
        cells = [_clean(value) for value in values]
        if all(cell is None for cell in cells):
            continue
        record = {}
        for column in (*REQUIRED_COLUMNS, *OPTIONAL_COLUMNS):
            index = positions.get(_normalise_header(column))
            record[column] = cells[index] if index is not None and index < len(cells) else None
        try:
            parsed.append(PeakReportRow.model_validate(record))
        except ValidationError as error:
            reason = "; ".join(f"{'.'.join(str(part) for part in item['loc'])}: {item['msg']}" for item in error.errors())
            rejected.append({"row": sheet_row, "policy_number": record["Policy Number"], "reason": reason})
    return parsed, rejected


def business_date(file_name: str | None) -> str:
    """Business date from ``peakreport_<mmddyy>_<hhmm>.xlsx``; today (UTC) when it cannot be parsed."""
    try:
        return datetime.strptime(file_name.split("_")[1], PeakReport.DATE_FORMAT).date().isoformat()
    except (AttributeError, IndexError, ValueError):
        return datetime.now(timezone.utc).date().isoformat()


@monitored_step(StepName.PEAK_INGESTION)
def peak_ingestion(batch: dict) -> dict:
    """Tonight's peak report: ``{"file_name", "rows" (PeakReportRow list), "rejected" (dict list)}``.

    Raises when the blob is missing, storage is not configured, or the sheet layout changed.
    """
    blob_data = ((batch.get("run_params") or {}).get("data") or {}).get("blob_data") or {}
    file_name = blob_data.get("file_name") or (blob_data.get("blob_name") or "").split("/")[-1] or None

    storage_url = get_env_variable("AZURE_STORAGE_URL")
    if not storage_url:
        raise RuntimeError("Peak report storage is not configured: set AZURE_STORAGE_URL")
    service = BlobService(storage_url)
    container = blob_data.get("container") or get_env_variable("AZURE_DATA_INGESTION_CONTAINER")
    blob_name = blob_data.get("blob_name")
    if not container or not blob_name:
        raise ValueError("Peak report blob is not known: run_params.data.blob_data needs container and blob_name")

    content = service.download_bytes(container_name=container, blob_name=blob_name)
    if content is None:
        raise FileNotFoundError(f"peak report not found: {container}/{blob_name}")

    workbook = load_workbook(BytesIO(content), read_only=True, data_only=True)
    try:
        rows_iter = workbook.worksheets[0].iter_rows(values_only=True)
        headers = next(rows_iter, ())
        rows, rejected = parse_rows(headers, rows_iter)
    finally:
        workbook.close()

    log_event("peak report loaded", output_data={"file_name": file_name, "rows": len(rows), "rejected": len(rejected)})
    return {"file_name": file_name, "rows": rows, "rejected": rejected}
