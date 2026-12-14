import contextvars
import json
import logging
import sys
from datetime import datetime, timezone
from threading import RLock

from src.accufile.telemetry.contracts import LogFields, LogRecord
from src.accufile.telemetry.everpulse_exporter import EverPulseExporter
from src.accufile.telemetry.run_metrics import run_metrics
from src.accufile.telemetry.tracing import current_trace_ids
from src.accufile.config.loader import get_env_variable



_context = contextvars.ContextVar("accufile_log_context", default={})
_configuration_lock = RLock()

everpulse = EverPulseExporter()
class RunTimeStreamHandler(logging.StreamHandler):
    def __init__(self, stream=None):
        super().__init__(stream)
        self._stream = stream

    @property
    def stream(self):
        return sys.stdout if self._stream is None else self._stream

    @stream.setter
    def stream(self, value):
        self._stream = value


class JsonFormatter(logging.Formatter):
    @staticmethod
    def _json_default(value):
        """Best-effort JSON serializer for rich runtime objects in log fields."""
        try:
            return str(value)
        except Exception:
            return "<unserializable>"
    def format(self, record):
        data = _log_record_of(record).to_log_dict(full_airflow_details=getattr(record, "full_airflow_details", False))
        return json.dumps(data, default=self._json_default)


class RunMetricsHandler(logging.Handler):
    """Buffers every ``accufile`` log line (structured or plain) for the run metrics file."""

    def emit(self, record):
        try:
            run_metrics.add(_log_record_of(record))
        except Exception:
            self.handleError(record)


def _log_record_of(record: logging.LogRecord) -> LogRecord:
    """The structured record of a log line; plain ``logger.info(...)`` calls are wrapped in the same structure."""
    log_record = getattr(record, "log_record", None)
    if log_record is None:
        log_record = _build_record(record.getMessage(), record.levelname, record.name, {})
        log_record.timestamp = datetime.fromtimestamp(record.created, timezone.utc).isoformat()
    if record.exc_info:
        log_record.error_type = record.exc_info[0].__name__
        log_record.error_message = str(record.exc_info[1])
    return log_record


def configure_logging(level=None,stream=None):
    configured_level = level if level is not None else get_env_variable("ACCUFILE_LOG_LEVEL", "INFO")
    if isinstance(configured_level,str):
        configured_level = getattr(logging, configured_level.upper(), logging.INFO)
    if not isinstance(configured_level, int):
        raise ValueError("Invalid logging level")
    logger = logging.getLogger("accufile")
    _configure_external_loggers()
    with _configuration_lock:
        handler = next((h for h in logger.handlers if getattr(h, "_accufile_handler", False)), None)
        if handler is None:
            handler = RunTimeStreamHandler(stream)
            handler._accufile_handler = True
            handler.setFormatter(JsonFormatter())
            logger.addHandler(handler)
        elif handler.stream is not stream:
            handler.setStream(stream)
        if not any(isinstance(h, RunMetricsHandler) for h in logger.handlers):
            logger.addHandler(RunMetricsHandler())
        logger.propagate =False
        logger.setLevel(configured_level)
    return logger

def _configure_external_loggers():
    """Tone down verbose third-party SDK request logging in task logs."""
    external_level_name = str(get_env_variable("ACCUFILE_EXTERNAL_LOG_LEVEL", "WARNING")).upper()
    external_level = getattr(logging, external_level_name, logging.WARNING)

    # Azure SDK HTTP wire logs are very noisy and usually not needed per task run.
    for name in (
        "azure",
        "azure.core.pipeline.policies.http_logging_policy",
        "azure.identity",
        "adlfs",
    ):
        ext_logger = logging.getLogger(name)
        ext_logger.setLevel(external_level)

def bind_context(**kwargs):
    """Bind log fields (validated by ``LogFields``) for the current task/step scope."""
    return _context.set({**_context.get(), **LogFields.clean(kwargs)})

def reset_context(token):
    _context.reset(token)


def current_context() -> dict:
    """Log fields bound for the current task/step scope."""
    return dict(_context.get())


def _build_record(message, level_name, logger_name, fields) -> LogRecord:
    return LogRecord.model_validate({
        **_context.get(),
        **LogFields.clean(fields),
        **current_trace_ids(),
        "message": message,
        "level": level_name,
        "logger": logger_name,
    })


def log_event(message, *, logger=None, level=logging.INFO, full_airflow_details=False, **fields):
    """Log one structured event. ``full_airflow_details`` logs the whole ``airflow_details`` block
    (conf, trigger event) instead of the compact dag_id/task_id/try_number.
    ``level`` is a ``logging`` level or its name (``"info"``, ``"error"``, ...)."""
    if isinstance(level, str):
        level = getattr(logging, level.upper(), logging.INFO)
    if logger is None:
        logger = logging.getLogger("accufile")
    log_record = _build_record(message, logging.getLevelName(level), logger.name, fields)
    logger.log(level, message, extra={"log_record": log_record, "full_airflow_details": full_airflow_details})
    everpulse.send(log_record)
   