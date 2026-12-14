"""Blob location helpers for telemetry files (the EverPulse preview in ``everpulse_exporter``)."""

import re

from src.accufile.config.loader import get_env_variable
from src.accufile.integrations.blob_client import BlobService


def is_enabled(key: str, default=False) -> bool:
    value = get_env_variable(key, default)
    if isinstance(value, str):
        return value.strip().lower() in ("1", "true", "yes")
    return bool(value)


def _safe_name(value: str | None, fallback: str) -> str:
    return re.sub(r"[^A-Za-z0-9_.-]", "_", (value or fallback).strip())[:180] or fallback


def correlation_blob_name(correlation_id: str | None, file_name: str) -> str:
    """``<ACCUFILE_BATCH_FOLDER>/<correlation_id>/<file_name>``: one folder per correlation id (producer + consumer)."""
    root_folder = str(get_env_variable("ACCUFILE_BATCH_FOLDER") or "").strip("/")
    parts = [root_folder] if root_folder else []
    parts.append(_safe_name(correlation_id, "unknown-correlation-id"))
    return "/".join([*parts, file_name])


def blob_target() -> tuple[BlobService, str] | None:
    """(BlobService, container) for telemetry files, or ``None`` when not configured."""
    storage_url = get_env_variable("AZURE_STORAGE_URL")
    container = get_env_variable("ACCUFILE_WORKFLOW_CONTAINER")
    if not storage_url or not container:
        return None
    return BlobService(storage_url), container
