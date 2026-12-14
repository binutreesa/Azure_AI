"""Extract required fields from OCR text with standards-grounded inference."""

import json

from pydantic import BaseModel, Field, StrictBool

from src.accufile.domain.contracts.workflow_contracts import FileValidatorRequest, ValidationFinding
from src.accufile.domain.models.rule import RuleSet
from src.accufile.inference.client import chat_completion
from src.accufile.inference.prompts import load_prompt
from src.accufile.integrations.standards_repository import retrieve_content_standards

MIN_CONFIDENCE = 0.70


class FieldResult(BaseModel):
    rule_id: str
    value: str | StrictBool | None
    confidence: float = Field(ge=0, le=1)


class FieldResponse(BaseModel):
    fields: list[FieldResult]


def validate_fields(request: FileValidatorRequest, rules: RuleSet) -> FileValidatorRequest:
    prompt = load_prompt("content_extraction", "v1")
    standards: dict[tuple[str, str], list[str]] = {}
    for policy in request.policies:
        if policy.failed_level is not None:
            continue
        selected = rules.select(product=policy.product, level=4)
        if not selected:
            raise ValueError(f"No active Level 4 rules for product '{policy.product}'")
        expected_types = {rule.document_type for rule in selected}
        actual_types = [document.document_type for document in policy.extracted_documents]
        if len(actual_types) != len(set(actual_types)) or set(actual_types) != expected_types:
            raise ValueError(f"Extracted documents do not match content rules for policy '{policy.policy_number}'")
        for document in policy.extracted_documents:
            document_rules = [rule for rule in selected if rule.document_type == document.document_type]
            fields = []
            for rule in document_rules:
                if not rule.field_name or not rule.field_name.strip():
                    raise ValueError(f"Missing field name for content rule '{rule.rule_id}'")
                key = (rule.document_type, rule.field_name)
                if key not in standards:
                    standards[key] = retrieve_content_standards(*key)
                fields.append({"rule_id": rule.rule_id, "field_name": rule.field_name, "standards": standards[key]})
            if not fields:
                raise ValueError(f"No content rules for document type '{document.document_type}'")
            response = chat_completion(
                system_prompt=prompt.system,
                user_prompt=json.dumps({
                    "document_type": document.document_type,
                    "fields": fields,
                    "pages": [page.model_dump() for page in document.pages],
                }, ensure_ascii=False),
                response_format=FieldResponse,
                temperature=prompt.temperature,
                max_completion_tokens=prompt.max_completion_tokens,
            )
            results = {item.rule_id: item for item in response.fields}
            expected = {rule.rule_id for rule in document_rules}
            if len(results) != len(response.fields) or results.keys() != expected:
                raise ValueError("Field extraction returned missing, duplicate, or unexpected rule IDs")
            for rule in document_rules:
                result = results[rule.rule_id]
                if result.confidence < MIN_CONFIDENCE:
                    message = f"Field '{rule.field_name}' extraction confidence is below {MIN_CONFIDENCE:.0%}; review required."
                elif result.value is None or result.value is False or (isinstance(result.value, str) and not result.value.strip()):
                    message = f"Required field '{rule.field_name}' not found in '{document.path}'."
                else:
                    continue
                policy.failed_level = 4
                policy.findings.append(ValidationFinding(rule_id=rule.rule_id, level=4, message=message))
    return request
