"""Level 3 document presence using the loaded Search rules."""

from src.accufile.domain.contracts.workflow_contracts import (
    DocumentMatch,
    FileValidatorRequest,
    FolderFile,
    PolicyValidation,
    ValidationFinding,
)
from src.accufile.domain.models.rule import Rule, RuleSet
from src.accufile.inference.file_matching import match_document_filenames
from src.accufile.integrations.standards_repository import retrieve_document_standards

LEVEL = 3
MIN_CONFIDENCE = 0.70
REVIEW_CONFIDENCE = 0.90


def _finding(policy: PolicyValidation, rule: Rule, message: str) -> None:
    policy.failed_level = LEVEL
    policy.findings.append(ValidationFinding(rule_id=rule.rule_id, level=LEVEL, message=message))


def _record(policy: PolicyValidation, rule: Rule, file: FolderFile, method: str, confidence: float) -> None:
    policy.document_matches.append(DocumentMatch(
        rule_id=rule.rule_id, document_type=rule.document_type, path=file.path,
        match_method=method, confidence=confidence,
    ))
    if method == "llm" and confidence < REVIEW_CONFIDENCE:
        policy.review_required = True
        policy.notes.append(f"Rule '{rule.rule_id}': LLM match '{file.path}' has confidence {confidence:.0%}; review.")


def validate_document_presence(request: FileValidatorRequest, rules: RuleSet) -> FileValidatorRequest:
    rules_by_product: dict[str, list[Rule]] = {}
    pending: dict[str, tuple[PolicyValidation, Rule, dict[str, FolderFile]]] = {}
    requests = []
    standards_by_type: dict[str, list[str]] = {}
    for policy in request.policies:
        if policy.failed_level is not None:
            continue
        if not policy.product or not policy.folder_path:
            raise ValueError(f"Missing product or folder path for policy '{policy.policy_number}'")
        product = policy.product.strip().lower()
        if product not in rules_by_product:
            selected = rules.select(product=product, level=LEVEL)
            if not selected:
                raise ValueError(f"No active Level 3 rules for product '{policy.product}'")
            if len({rule.rule_id for rule in selected}) != len(selected):
                raise ValueError(f"Duplicate Level 3 rule ID for product '{policy.product}'")
            for rule in selected:
                if (
                    rule.rule_type != "document_presence"
                    or not rule.document_type.strip()
                    or not rule.field_name
                    or not rule.match_keywords
                    or any(not keyword.strip() for keyword in rule.match_keywords)
                ):
                    raise ValueError(f"Unsupported Level 3 rule '{rule.rule_id}'")
            rules_by_product[product] = selected
        policy.document_matches = []
        for rule in rules_by_product[product]:
            folder = policy.resolved_folders.get(rule.field_name)
            if folder is None:
                raise ValueError(f"Folder template '{rule.field_name}' for rule '{rule.rule_id}' was not resolved")
            files = {file.path.rsplit("/", 1)[-1]: file for file in policy.inventory if file.path.rpartition("/")[0] == folder}
            candidates = [
                file for name, file in files.items()
                if any(keyword.strip().casefold() in name.casefold() for keyword in rule.match_keywords)
            ]
            if len(candidates) > 1:
                _finding(policy, rule, f"Multiple files match '{rule.document_type}' in '{folder}'; review required.")
            elif candidates:
                _record(policy, rule, candidates[0], "keyword", 1.0)
            elif files:
                if rule.document_type not in standards_by_type:
                    standards_by_type[rule.document_type] = retrieve_document_standards(rule.document_type)
                request_id = str(len(requests))
                pending[request_id] = (policy, rule, files)
                requests.append({
                    "request_id": request_id, "document_type": rule.document_type,
                    "keywords": rule.match_keywords, "candidates": sorted(files),
                    "standards": standards_by_type[rule.document_type],
                })
            else:
                _finding(policy, rule, f"No '{rule.document_type}' document found in '{folder}'.")

    if requests:
        response = match_document_filenames(requests)
        suggestions = {item.request_id: item for item in response.matches}
        if len(suggestions) != len(response.matches) or suggestions.keys() != pending.keys():
            raise ValueError("LLM document matching returned missing, duplicate, or unexpected request IDs")
        for request_id, (policy, rule, files) in pending.items():
            matches = suggestions[request_id].candidates
            names = [item.filename for item in matches]
            if len(set(names)) != len(names) or any(name not in files for name in names):
                raise ValueError(f"LLM document matching returned invalid candidates for request '{request_id}'")
            accepted = [item for item in matches if item.confidence >= MIN_CONFIDENCE]
            if len(accepted) > 1:
                _finding(policy, rule, f"Multiple files match '{rule.document_type}' by LLM; review required.")
            elif accepted:
                item = accepted[0]
                _record(policy, rule, files[item.filename], "llm", item.confidence)
            else:
                _finding(policy, rule, f"No '{rule.document_type}' document matched with sufficient confidence.")
    return request
