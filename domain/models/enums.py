from enum import StrEnum


class Severity(StrEnum):
    """BRD AA-01 / Appendix G. Null until severity scoring runs."""

    CRITICAL = "Critical"
    HIGH = "High"
    MEDIUM = "Medium"
    LOW = "Low"


class PolicyStatus(StrEnum):
    """Review status of a policy in the tracker (set by file validation)."""

    OPEN = "open"
    IN_REVIEW = "in_review"
    COMPLETE = "complete"
    CLOSED = "closed"  # dropped from the peak report with no open issues (report analyst)


class DeltaStatus(StrEnum):
    """Status of a policy after comparing today's peak report with yesterday's snapshot (Report Analyst)."""

    NEW = "NEW"
    CHANGED = "CHANGED"
    UNCHANGED = "UNCHANGED"
    CLOSED = "CLOSED"  # dropped from the report and has no open tracker issues
    OPEN = "OPEN"  # dropped from the report but still has open tracker issues
