from enum import StrEnum, unique

# Correlation id of a producer run, e.g. batch_20261203_2200_4821930475610238 (contracts + producer DAG param).
CORRELATION_ID_PATTERN = r"^batch_\d{8}_\d{4}_\d{16}$"
# Event field carrying the W3C trace context from producer to consumer (event publisher + telemetry).
TRACE_CONTEXT_FIELD = "trace_context"


class Orchestrator(StrEnum):
    AIRFLOW = "airflow"


class Workflow(StrEnum):
    """Logical workflow of a DAG (telemetry: EverPulse transaction, run metrics)."""

    PRODUCER = "producer"
    CONSUMER = "consumer"


class StepStatus(StrEnum):
    """Lifecycle status of a task / step / DAG run in logs, EverPulse events and run metrics."""

    STARTED = "STARTED"
    RUNNING = "RUNNING"
    SUCCESS = "SUCCESS"
    FAILED = "FAILED"


class WorkflowStatus(StrEnum):
    """Status handed from one consumer task to the next (task results)."""

    READY_FOR_VALIDATION = "READY_FOR_VALIDATION"
    VALIDATION_COMPLETED = "VALIDATION_COMPLETED"
    VALIDATION_SKIPPED = "VALIDATION_SKIPPED"


class EventType(StrEnum):
    BLOB_CREATED = "blob_created"
    TASK_TRIGGER = "accufile_start_task_trigger"

    EMIT_LOGS = "emit_logs"


class DagId(StrEnum):
    ACCUFILE_PRODUCER = "accufile_peak_ingestor_scheduler_dag"
    ACCUFILE_START_DAG = "accufile_automation_start_dag" #DONOT change this name 


# Span names (``@monitored_step``): every task and step must have its own name, so each span in
# the trace / run metrics is identified by its step name. Checked below.
@unique
class ProducerDagTasks(StrEnum):
    HEALTH_CHECK = "accufile_health_check"
    PEAK_REPORT_DISCOVERY = "accufile_peak_report_availability_check"
    PUBLISH_EVENT = "accufile_publish_ready_event"

@unique
class ConsumerDagTasks(StrEnum):
    REPORT_ANALYST = "accufile_report_analyst"
    FILE_VALIDATION = "accufile_file_validation_and_scoring"

@unique
class StepName(StrEnum):
    # Report analyst task (plain Python, writes to SQL)
    PEAK_INGESTION = "accufile_peak_ingestion"
    ELIGIBILITY_CHECK = "accufile_eligibility_check"
    DELTA_DETECTION = "accufile_delta_detection"
    PERSIST_RESULT = "accufile_persist_result"
    # File validation task
    FOLDER_DISCOVERY = "accufile_folder_discovery"
    STRUCTURE_VALIDATION = "accufile_structure_validation"
    DOCUMENT_PRESENCE = "accufile_document_presence"
    CONTENT_VALIDATION = "accufile_content_validation"
    SEVERITY_SCORING = "accufile_severity_scoring"


_SPAN_NAMES = [*ProducerDagTasks, *ConsumerDagTasks, *StepName]
if len(set(_SPAN_NAMES)) != len(_SPAN_NAMES):
    raise ValueError(f"Duplicate task/step (span) names: {sorted({n for n in _SPAN_NAMES if _SPAN_NAMES.count(n) > 1})}")


class ValidationRule(StrEnum):
    """BRD Appendix E rule ids (added as each level is implemented)."""

    REQUIRED_FIELDS_PRESENT = "LEVEL-00"  # peak report row has the fields validation needs
    INSURED_FOLDER_EXISTS = "LEVEL-01"   


class PeakReport(StrEnum):
    FOLDER = "peak-reports"
    FILE_PREFIX = "peakreport_"
    PATTERN = r"^peakreport_{date}_\d{4}(?:\d{2})?\.xlsx$"  # time is hhmm or hhmmss
    DATE_FORMAT = "%m%d%y"  # replaces {date} in PATTERN: mmddyy

# BRD RA-02: policy-number prefixes in scope for the report analyst in Release 1.
ELIGIBLE_POLICY_PREFIXES = ("1BPA", "4PA", "AHP", "AHB")

class InsuredRootFolderMatch(StrEnum):
    EXACT = "exact"
    NORMALISED = "normalised"
    FUZZY = "fuzzy"
    LLM = "llm"
    