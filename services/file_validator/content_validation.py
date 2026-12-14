"""Level 4 OCR for active content rules.

Each Search rule must specify a document_type matching Level 3 and a required
field_name. The extracted pages stay in memory for field validation.
"""

from pathlib import Path

from src.accufile.config.loader import get_env_variable
from src.accufile.domain.contracts.workflow_contracts import (
    ExtractedDocument,
    FileValidatorRequest,
    PolicyValidation,
    ValidationFinding,
)
from src.accufile.domain.models.rule import Rule, RuleSet
from src.accufile.integrations.blob_client import BlobService
from src.accufile.integrations.pdf_ocr import InvalidPdfError, PdfOcr

from .folder_discovery import LOCAL_DATA

LEVEL = 4


def _fail(policy: PolicyValidation, rule: Rule, message: str) -> None:
    policy.failed_level = LEVEL
    policy.findings.append(ValidationFinding(rule_id=rule.rule_id, level=LEVEL, message=message))


def extract_content(request: FileValidatorRequest, rules: RuleSet) -> FileValidatorRequest:
    rules_by_product: dict[str, list[Rule]] = {}
    blob_client: BlobService | None = None
    ocr: PdfOcr | None = None
    for policy in request.policies:
        if policy.failed_level is not None:
            continue
        if not policy.product:
            raise ValueError(f"Missing product for policy '{policy.policy_number}'")
        product = policy.product.strip().lower()
        if product not in rules_by_product:
            selected = rules.select(product=product, level=LEVEL)
            if not selected:
                raise ValueError(f"No active Level 4 rules for product '{policy.product}'")
            if len({rule.rule_id for rule in selected}) != len(selected):
                raise ValueError(f"Duplicate Level 4 rule ID for product '{policy.product}'")
            for rule in selected:
                if rule.rule_type != "content" or not rule.document_type.strip() or not rule.field_name or not rule.field_name.strip():
                    raise ValueError(f"Unsupported Level 4 rule '{rule.rule_id}'")
            rules_by_product[product] = selected
        policy.extracted_documents = []
        seen_types: set[str] = set()
        for rule in rules_by_product[product]:
            if rule.document_type in seen_types:
                continue
            seen_types.add(rule.document_type)
            matches = {match.path for match in policy.document_matches if match.document_type == rule.document_type}
            if len(matches) != 1:
                raise ValueError(
                    f"Expected one presence-validated '{rule.document_type}' document for "
                    f"policy '{policy.policy_number}', found {len(matches)}"
                )
            path = next(iter(matches))
            if Path(path).suffix.lower() != ".pdf":
                _fail(policy, rule, f"Document '{path}' is not a PDF; OCR extraction is not supported.")
                continue

            container = get_env_variable("AZURE_DATA_INGESTION_CONTAINER")
            if not container:
                raise RuntimeError("AZURE_DATA_INGESTION_CONTAINER is required for content extraction.")
            if policy.inventory_source == "local":
                root = (LOCAL_DATA / container).resolve()
                target = (root / path).resolve()
                if root not in target.parents:
                    raise ValueError(f"Local document path is outside the data container: '{path}'")
                content = target.read_bytes()
            else:
                if blob_client is None:
                    storage_url = get_env_variable("AZURE_STORAGE_URL")
                    if not storage_url:
                        raise RuntimeError("AZURE_STORAGE_URL is required for content extraction.")
                    blob_client = BlobService(storage_url)
                content = blob_client.download_bytes(container_name=container, blob_name=path)
                if content is None:
                    raise FileNotFoundError(f"Document not found in storage: '{path}'")
            if ocr is None:
                ocr = PdfOcr()
            try:
                pages = ocr.extract(content)
            except InvalidPdfError:
                _fail(policy, rule, f"Document '{path}' cannot be read as a PDF.")
                continue
            if not any(page.text.strip() for page in pages):
                _fail(policy, rule, f"No text could be extracted from document '{path}'.")
                continue
            policy.extracted_documents.append(ExtractedDocument(document_type=rule.document_type, path=path, pages=pages))
    return request
