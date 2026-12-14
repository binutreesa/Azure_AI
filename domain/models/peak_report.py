"""Peak report row: the Excel columns the Report Analyst needs, validated when the sheet is parsed."""

from collections import Counter
from datetime import date, datetime, timedelta
from decimal import Decimal
from typing import Annotated, Any, Iterable

from pydantic import BaseModel, BeforeValidator, ConfigDict, Field, field_validator

# Excel stores dates as day counts from this epoch (1900 date system, as used by openpyxl).
_EXCEL_EPOCH = date(1899, 12, 30)


def _excel_date(value: Any) -> Any:
    if isinstance(value, bool):
        return value
    if isinstance(value, (int, float)):
        return _EXCEL_EPOCH + timedelta(days=int(value))
    if isinstance(value, datetime):
        return value.date()
    return value


ExcelDate = Annotated[date, BeforeValidator(_excel_date)]

# Attributes compared with the prior snapshot (BRD RA-05).
TRACKED_ATTRIBUTES = ("insured_name", "lob", "transaction_type", "effective_date", "expiry_date")

# Downstream contract: the sheet columns every peak report must provide (27 columns exist; others are ignored).
REQUIRED_COLUMNS = (
    "Policy Number",
    "Insured Name",
    "Product Name",
    "Submission Status",
    "Policy Effective Date",
    "Policy Expiration Date",
    "Bound Premium",
    "Business Segment Name",
)
# Read when present; the transaction type column is not confirmed yet (see BRD open questions).
OPTIONAL_COLUMNS = ("Submission Type Desc",)


class PeakReportRow(BaseModel):
    model_config = ConfigDict(str_strip_whitespace=True, populate_by_name=True, extra="ignore")

    policy_id: str = Field(..., min_length=1, validation_alias="Policy Number")
    insured_name: str = Field(..., min_length=1, validation_alias="Insured Name")
    product: str = Field(..., min_length=1, validation_alias="Product Name")
    status: str = Field(..., min_length=1, validation_alias="Submission Status")
    effective_date: ExcelDate = Field(..., validation_alias="Policy Effective Date")
    expiry_date: ExcelDate = Field(..., validation_alias="Policy Expiration Date")
    premium: Decimal | None = Field(None, validation_alias="Bound Premium")
    lob: str | None = Field(None, validation_alias="Business Segment Name")
    transaction_type: str | None = Field(None, validation_alias="Submission Type Desc")

    @field_validator("policy_id")
    @classmethod
    def _policy_id_upper(cls, value: str) -> str:
        return value.upper()

    @field_validator("premium")
    @classmethod
    def _premium_not_negative(cls, value: Decimal | None) -> Decimal | None:
        if value is not None and value < 0:
            raise ValueError("Bound Premium must not be negative")
        return value

    def tracked_attributes(self) -> dict[str, Any]:
        return {name: getattr(self, name) for name in TRACKED_ATTRIBUTES}


def duplicate_policy_ids(rows: Iterable[PeakReportRow]) -> list[str]:
    """Policy numbers that appear more than once in the report."""
    counts = Counter(row.policy_id for row in rows)
    return sorted(policy_id for policy_id, count in counts.items() if count > 1)
