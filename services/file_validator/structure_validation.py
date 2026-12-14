"""Level 2 folder structure validation using the loaded Search rules."""

from datetime import date
from pathlib import Path

from src.accufile.config.loader import get_env_variable
from src.accufile.domain.contracts.workflow_contracts import FileValidatorRequest, PolicyValidation, ValidationFinding
from src.accufile.domain.models.rule import Rule, RuleSet
from src.accufile.integrations.blob_client import BlobService

from .folder_discovery import LOCAL_DATA

LEVEL = 2


def _ordered_rules(rules: RuleSet, product: str) -> tuple[set[str], list[Rule]]:
    roots = rules.select(product=product, level=1)
    selected = rules.select(product=product, level=LEVEL)
    if not selected:
        raise ValueError(f"No active Level 2 rules for product '{product}'")
    root_ids = {rule.rule_id for rule in roots if (rule.rule_type, rule.document_type) == ("structure", "insured_folder")}
    if not root_ids:
        raise ValueError(f"No insured-folder rule for product '{product}'")
    by_id = {rule.rule_id: rule for rule in selected}
    if len(by_id) != len(selected) or root_ids.intersection(by_id):
        raise ValueError(f"Duplicate structure rule ID for product '{product}'")
    paths = {rule.rule_id: "{insured_folder}" for rule in roots if rule.rule_id in root_ids}
    ordered = []
    pending = list(selected)
    while pending:
        ready = [rule for rule in pending if rule.parent_rule_id in paths]
        if not ready:
            raise ValueError(f"Missing or cyclic parent for structure rules: {', '.join(rule.rule_id for rule in pending)}")
        for rule in ready:
            parent_template = paths[rule.parent_rule_id]
            expected_template = f"{parent_template}/{{{rule.document_type}}}"
            if (
                rule.rule_type != "structure"
                or not rule.document_type.endswith("_folder")
                or rule.field_name != expected_template
                or not rule.match_keywords
                or any(
                    not name.strip() or name in (".", "..") or any(char in name for char in "{}/\\")
                    for name in rule.match_keywords
                )
                or ("YYYY-YYYY" in rule.match_keywords and rule.match_keywords != ["YYYY-YYYY"])
            ):
                raise ValueError(f"Unsupported Level 2 rule '{rule.rule_id}'")
            paths[rule.rule_id] = expected_template
            ordered.append(rule)
            pending.remove(rule)
    return root_ids, ordered


def _expected_names(rule: Rule, policy: PolicyValidation) -> list[str]:
    if rule.match_keywords != ["YYYY-YYYY"]:
        return rule.match_keywords
    years = [date.today().year]
    if policy.effective_date:
        years.append(date.fromisoformat(policy.effective_date).year)
    return list(dict.fromkeys(f"{year}-{year + 1}" for year in years))


def validate_structure(request: FileValidatorRequest, rules: RuleSet) -> FileValidatorRequest:
    policies = [policy for policy in request.policies if policy.failed_level is None]
    if not policies:
        return request
    storage_url = get_env_variable("AZURE_STORAGE_URL")
    container = get_env_variable("AZURE_DATA_INGESTION_CONTAINER")
    root = str(get_env_variable("ACCUFILE_UW_ROOT_FOLDER") or "").strip("/")
    if not storage_url or not container:
        raise ValueError("Storage URL and data container are required for structure validation")
    client = BlobService(storage_url)
    local_root = LOCAL_DATA / container
    use_local = not client.list_folders(container_name=container, folder_name=root) and (local_root / root).is_dir()
    rules_by_product: dict[str, tuple[set[str], list[Rule]]] = {}
    folder_cache: dict[str, list[str]] = {}

    def list_children(path: str) -> list[str]:
        if path not in folder_cache:
            if use_local:
                directory = local_root / Path(path)
                folder_cache[path] = sorted(item.name for item in directory.iterdir() if item.is_dir())
            else:
                folder_cache[path] = client.list_folders(container_name=container, folder_name=path)
        return folder_cache[path]

    for policy in policies:
        if not policy.product or not policy.folder_path:
            raise ValueError(f"Missing product or folder path for policy '{policy.policy_number}'")
        product = policy.product.strip().lower()
        if product not in rules_by_product:
            rules_by_product[product] = _ordered_rules(rules, product)
        root_ids, selected_rules = rules_by_product[product]
        paths: dict[str, str | None] = {rule_id: policy.folder_path for rule_id in root_ids}
        resolved_folders = {"{insured_folder}": policy.folder_path}
        for rule in selected_rules:
            parent = paths[rule.parent_rule_id]
            if parent is None:
                paths[rule.rule_id] = None
                continue
            expected = _expected_names(rule, policy)
            children = list_children(parent)
            name = next((candidate for candidate in expected if candidate in children), None)
            if name is None:
                policy.failed_level = LEVEL
                policy.findings.append(ValidationFinding(
                    rule_id=rule.rule_id,
                    level=LEVEL,
                    message=f"Folder not found under '{parent}'; expected one of {expected}.",
                ))
                paths[rule.rule_id] = None
            else:
                paths[rule.rule_id] = f"{parent}/{name}"
                existing = resolved_folders.get(rule.field_name)
                if existing is not None and existing != paths[rule.rule_id]:
                    raise ValueError(f"Structure rules resolve '{rule.field_name}' to different folders")
                resolved_folders[rule.field_name] = paths[rule.rule_id]
        policy.resolved_folders = resolved_folders
    return request
