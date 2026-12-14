"""Azure Blob Storage operations.

Authenticates with the pod's managed identity (``DefaultAzureCredential``), so
no storage key or connection string is needed. The identity needs the
``Storage Blob Data Reader`` role on the storage account or container.
"""

import heapq
import re
from datetime import datetime, timezone

from azure.identity import DefaultAzureCredential
from azure.storage.blob import BlobServiceClient


class BlobService:
	def __init__(self, storage_url: str):
		if not storage_url:
			raise ValueError("BlobService requires a storage account URL.")
		self._client = BlobServiceClient(account_url=storage_url, credential=DefaultAzureCredential())

	def read_data(
		self,
		*,
		container_name: str,
		folder_name: str,
		file_prefix: str,
		pattern: str,
		report_date: datetime,
		date_format: str,
	) -> dict | None:
		"""Return metadata for the latest file in ``container_name/folder_name`` matching ``pattern``.

		``pattern`` is a regex matched against the file name (without the
		folder). A ``{date}`` placeholder in it is replaced with ``report_date``
		formatted by ``date_format``. Only blobs whose name starts with
		``folder_name/file_prefix`` are listed. When several files match, the
		one whose name sorts last wins, so names must embed a sortable time.

		Returns ``None`` when nothing matches.
		"""
		folder = folder_name.strip("/")
		name_regex = re.compile(pattern.replace("{date}", report_date.strftime(date_format)))

		container_client = self._client.get_container_client(container_name)
		matches = [
			blob
			for blob in container_client.list_blobs(name_starts_with=f"{folder}/{file_prefix}")
			if name_regex.match(blob.name[len(folder) + 1:])
		]
		if not matches:
			return None

		latest = max(matches, key=lambda b: b.name)
		return {
			"container": container_name,
			"folder": folder,
			"file_name": latest.name[len(folder) + 1:],
			"blob_name": latest.name,
			"blob_url": container_client.get_blob_client(latest.name).url,
			"last_modified": latest.last_modified.isoformat() if latest.last_modified else None,
			"size_bytes": latest.size,
		}

	def list_files(self, *, container_name: str, folder_name: str, limit: int = 5) -> list[dict]:
		"""Return the ``limit`` most recently modified files directly in ``container_name/folder_name``.

		Files in subfolders are excluded. Newest first.
		"""
		folder = folder_name.strip("/")
		container_client = self._client.get_container_client(container_name)
		files = (
			blob
			for blob in container_client.list_blobs(name_starts_with=f"{folder}/")
			if "/" not in blob.name[len(folder) + 1:]
		)
		oldest = datetime.min.replace(tzinfo=timezone.utc)
		latest = heapq.nlargest(limit, files, key=lambda b: b.last_modified or oldest)
		return [
			{
				"file_name": blob.name[len(folder) + 1:],
				"last_modified": blob.last_modified.isoformat() if blob.last_modified else None,
			}
			for blob in latest
		]

	def upload_text(self, *, container_name: str, blob_name: str, text: str, overwrite: bool = True) -> None:
		"""Upload UTF-8 text to ``container_name/blob_name``."""
		if not container_name:
			raise ValueError("container_name is required")
		if not blob_name:
			raise ValueError("blob_name is required")

		container_client = self._client.get_container_client(container_name)
		blob_client = container_client.get_blob_client(blob_name)
		blob_client.upload_blob(text.encode("utf-8"), overwrite=overwrite)

	def download_text(self, *, container_name: str, blob_name: str) -> str | None:
		"""Return the UTF-8 text of ``container_name/blob_name``, or ``None`` if it does not exist."""
		blob_client = self._client.get_container_client(container_name).get_blob_client(blob_name)
		if not blob_client.exists():
			return None
		return blob_client.download_blob().readall().decode("utf-8")

	def download_bytes(self, *, container_name: str, blob_name: str) -> bytes | None:
		"""Return the content of ``container_name/blob_name``, or ``None`` if it does not exist."""
		blob_client = self._client.get_container_client(container_name).get_blob_client(blob_name)
		if not blob_client.exists():
			return None
		return blob_client.download_blob().readall()

	def list_folders(self, *, container_name: str, folder_name: str) -> list[str]:
		"""Names of the immediate subfolders of ``container_name/folder_name`` (sorted).

		Works for flat Blob Storage (virtual folders) and ADLS Gen2, where an empty
		directory exists only as a marker blob with ``hdi_isfolder=true``.
		"""
		folder = folder_name.strip("/")
		prefix = f"{folder}/" if folder else ""
		container_client = self._client.get_container_client(container_name)
		names = set()
		for item in container_client.walk_blobs(name_starts_with=prefix, delimiter="/", include=["metadata"]):
			is_marker = (getattr(item, "metadata", None) or {}).get("hdi_isfolder") == "true"
			if item.name.endswith("/") or is_marker:
				names.add(item.name[len(prefix):].rstrip("/"))
		return sorted(name for name in names if name)

	def list_blobs(self, *, container_name: str, folder_name: str) -> list[dict]:
		"""Files under ``container_name/folder_name``, recursively, with a content fingerprint.

		ADLS Gen2 directory markers are excluded. ``fingerprint`` is the content MD5 (hex),
		or the ETag when the blob has no MD5.
		"""
		folder = folder_name.strip("/")
		container_client = self._client.get_container_client(container_name)
		files = []
		for blob in container_client.list_blobs(name_starts_with=f"{folder}/", include=["metadata"]):
			if (blob.metadata or {}).get("hdi_isfolder") == "true":
				continue
			md5 = blob.content_settings.content_md5 if blob.content_settings else None
			files.append({
				"path": blob.name,
				"relative_path": blob.name[len(folder) + 1:],
				"size_bytes": blob.size,
				"last_modified": blob.last_modified.isoformat() if blob.last_modified else None,
				"fingerprint": bytes(md5).hex() if md5 else (blob.etag or "").strip('"') or None,
			})
		return files
