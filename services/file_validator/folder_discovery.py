"""Level 1 - folder discovery (BRD 3.1, FV-04, VAL-01).

For each policy the report analyst selected (delta file), look for the insured's underwriting
folder in ADLS Gen2 (``Insured Name / Year-Year / UW Docs | Policy``, BRD Appendix C) and record
the files in it (folder inventory: path and content fingerprint).

The insured name is matched to a folder in four passes, each later pass only for the policies
still unmatched: exact name -> normalised name -> fuzzy similarity -> one bulk LLM call.
Every match records ``match_method`` and a note.

* Exact match -> ``folder_path`` and ``inventory`` are set for structure validation (Level 2).
* Normalised / fuzzy / LLM match -> ``folder_path`` is set to the suggested folder for the reviewer,
  but it is a Level 1 FAIL (folder name must equal the insured name); later levels skip the policy.
* Folder missing -> Level 1 FAIL; later levels skip the policy (severity Critical).

The delta file lists policy numbers; insured details are read from the policy tracker.
"""

import hashlib
import json
import re
from collections import Counter
from datetime import datetime, timezone
from difflib import SequenceMatcher, get_close_matches
from pathlib import Path
from urllib.parse import unquote, urlparse

from src.accufile.config.loader import get_env_variable
from src.accufile.domain.contracts.workflow_contracts import (
    DeltaFile,
    FileValidatorRequest,
    FolderFile,
    PolicyValidation,
    ValidationFinding,
)
from src.accufile.domain.enums.constants import InsuredRootFolderMatch, ValidationRule
from src.accufile.domain.models.rule import Rule, RuleSet
from src.accufile.inference.folder_matching import match_insured_folders
from src.accufile.integrations.blob_client import BlobService
from src.accufile.telemetry.logging import log_event

LEVEL = 1
FUZZY_CUTOFF = 0.88  # minimum similarity (0-1) of the normalised names for a fuzzy match
LLM_CANDIDATES = 10  # closest folders sent to the LLM per unmatched insured
LLM_CANDIDATE_CUTOFF = 0.4  # minimum similarity for a folder to be an LLM candidate
# Fields a policy needs for validation (the product selects its rules).
REQUIRED_FIELDS = ("policy_number", "insured_name", "product")
# Rule (rule_type, document_type) that defines the insured folder.
FOLDER_RULE = ("structure", "insured_folder")
# TODO: remove - local synthetic copy of the blob containers (``<container>/<path>``), used while the
#       underwriting folders are not in blob yet.
LOCAL_DATA = Path(__file__).resolve().parents[2] / "blob_containers"


def normalise_name(name: str | None) -> str:
    """Matching key for insured / folder names: case, spacing and punctuation are ignored.

    ``Acme Corp``, ``ACME_CORP``, ``Acme-Corp.`` and ``AcmeCorp`` all give ``acmecorp``.
    """
    return re.sub(r"[^a-z0-9]", "", (name or "").lower().replace("&", "and"))


def load_delta(delta_path: str, blob_service: BlobService) -> DeltaFile:
    """The delta file; ``delta_path`` is ``<container>/<blob name>`` or a blob URL."""
    path = urlparse(delta_path).path if delta_path.startswith(("http://", "https://")) else delta_path
    container, _, blob_name = unquote(path).strip("/").partition("/")
    text = blob_service.download_text(container_name=container, blob_name=blob_name)
    if text is None:
        raise FileNotFoundError(f"delta file not found: {delta_path}")
    return DeltaFile.model_validate(json.loads(text))


def _folder_index(folders: list[str]) -> dict[str, list[str]]:
    """Normalised name -> the folders that give it (several when names differ only in punctuation)."""
    index: dict[str, list[str]] = {}
    for folder in folders:
        index.setdefault(normalise_name(folder), []).append(folder)
    return index


def _matched(policy: PolicyValidation, folder: str, method: InsuredRootFolderMatch, note: str) -> str:
    policy.match_method = method
    policy.notes.append(note)
    return folder


def _expected_names(rule: Rule, policy: PolicyValidation) -> list[str]:
    """Folder names the rule accepts for this insured (``{insured_name}`` is replaced)."""
    return [keyword.replace("{insured_name}", policy.insured_name or "").strip() for keyword in rule.match_keywords]


def _match_exact(policy: PolicyValidation, folders: set[str], rule: Rule) -> str | None:
    name = next((name for name in _expected_names(rule, policy) if name in folders), None)
    if name is None:
        return None
    return _matched(policy, name, InsuredRootFolderMatch.EXACT, f"Folder matched exactly ({rule.rule_id}): '{name}'.")


def _match_normalised(policy: PolicyValidation, index: dict[str, list[str]]) -> str | None:
    candidates = index.get(normalise_name(policy.insured_name), [])
    if not candidates:
        return None
    if len(candidates) > 1:
        # Ambiguous folder matches are an open business question: use the first, flag for review.
        policy.notes.append(f"Several folders match the insured name: {candidates}; using '{candidates[0]}'.")
    return _matched(
        policy, candidates[0], InsuredRootFolderMatch.NORMALISED,
        f"Folder matched after ignoring case, spacing and punctuation: "
        f"insured '{policy.insured_name}' -> folder '{candidates[0]}'.",
    )


def _match_fuzzy(policy: PolicyValidation, index: dict[str, list[str]]) -> str | None:
    key = normalise_name(policy.insured_name)
    close = get_close_matches(key, list(index), n=1, cutoff=FUZZY_CUTOFF)
    if not close:
        return None
    folder = index[close[0]][0]
    score = SequenceMatcher(None, key, close[0]).ratio()
    return _matched(
        policy, folder, InsuredRootFolderMatch.FUZZY,
        f"Folder matched by name similarity ({score:.2f}): insured '{policy.insured_name}' -> folder '{folder}'. "
        "Needs reviewer confirmation.",
    )


def _llm_candidates(policy: PolicyValidation, index: dict[str, list[str]]) -> list[str]:
    """Closest folders to the insured name, so the LLM prompt stays small."""
    keys = get_close_matches(normalise_name(policy.insured_name), list(index), n=LLM_CANDIDATES, cutoff=LLM_CANDIDATE_CUTOFF)
    return [folder for key in keys for folder in index[key]][:LLM_CANDIDATES]


def _match_llm(policies: list[PolicyValidation], index: dict[str, list[str]]) -> dict[str, str]:
    """One bulk LLM call for the still-unmatched policies; returns ``{policy_number: folder}``."""
    requests = []
    candidates_by_policy = {}
    for policy in policies:
        candidates = _llm_candidates(policy, index)
        if candidates:
            candidates_by_policy[policy.policy_number] = candidates
            requests.append({"policy_number": policy.policy_number, "insured_name": policy.insured_name, "candidates": candidates})
    if not requests:
        return {}

    suggestions = match_insured_folders(requests)

    matched = {}
    for policy in policies:
        suggestion = suggestions.get(policy.policy_number)
        if suggestion is None or not suggestion.folder:
            continue
        folder = suggestion.folder
        # Guardrail: the LLM may only pick one of the candidate folders it was given.
        if folder not in candidates_by_policy.get(policy.policy_number, []):
            policy.notes.append(f"LLM suggested folder '{folder}', which is not one of the candidate folders; ignored.")
            continue
        matched[policy.policy_number] = _matched(
            policy, folder, InsuredRootFolderMatch.LLM,
            f"Folder matched by LLM (confidence {suggestion.confidence}): "
            f"insured '{policy.insured_name}' -> folder '{folder}'. "
            f"Reason: {suggestion.reason or 'not given'}. Needs reviewer confirmation.",
        )
    return matched


def _fail(policy: PolicyValidation, message: str, rule: str = ValidationRule.INSURED_FOLDER_EXISTS) -> None:
    policy.failed_level = LEVEL
    policy.findings.append(ValidationFinding(rule_id=rule, level=LEVEL, message=message))


def build_policies(delta: DeltaFile, repository) -> list[PolicyValidation]:
    """One ``PolicyValidation`` per ``to_validate`` entry; a policy missing a ``REQUIRED_FIELDS`` value fails Level 1."""
    reasons: dict[str, list[str]] = {}
    for reason, policy_numbers in delta.reason.items():
        for policy_number in policy_numbers:
            reasons.setdefault(str(policy_number).strip(), []).append(reason)

    trackers = repository.tracker_by_policy()
    policies = []
    for entry in delta.to_validate:
        policy_number = entry.strip()
        tracked = trackers.get(policy_number)
        if tracked is None:
            raise ValueError(f"Policy '{policy_number}' from delta not found in policy tracker")
        policy = PolicyValidation(
            policy_number=policy_number or None,
            insured_name=tracked.insured_name,
            product=tracked.product,
            effective_date=tracked.effective_date.isoformat() if tracked.effective_date else None,
        )
        if policy.policy_number in reasons:
            policy.notes.append(f"Selected for validation: {', '.join(reasons[policy.policy_number])}.")
        missing = [field for field in REQUIRED_FIELDS if not str(getattr(policy, field) or "").strip()]
        if missing:
            _fail(
                policy,
                f"Policy tracker is missing required field(s): {', '.join(missing)}; folder discovery skipped.",
                ValidationRule.REQUIRED_FIELDS_PRESENT,
            )
        policies.append(policy)
    return policies


def match_folders(policies: list[PolicyValidation], folders: list[str], rules_by_product: dict[str, list[Rule]]) -> dict[str, str]:
    """``{policy_number: folder}`` for the policies whose insured folder was found.

    Exact (names from the insured-folder rule), normalised and fuzzy matching run per policy; the
    policies still unmatched then go to the LLM in one bulk call. Policies that already failed are skipped.
    """
    folder_set, index = set(folders), _folder_index(folders)
    matched: dict[str, str] = {}
    unmatched: list[PolicyValidation] = []
    for policy in policies:
        if policy.failed_level is not None:
            continue
        folder = (
            _match_exact(policy, folder_set, rules_by_product[policy.product.strip().lower()][0])
            or _match_normalised(policy, index)
            or _match_fuzzy(policy, index)
        )
        if folder:
            matched[policy.policy_number] = folder
        else:
            unmatched.append(policy)
    matched.update(_match_llm(unmatched, index))
    return matched


def discover_folders(request: FileValidatorRequest, rules: RuleSet, repository) -> FileValidatorRequest | None:
    """Run Level 1 for every policy in the request's delta file; returns the request with ``policies`` set.

    ``rules`` are the run's validation rules (loaded once); the insured-folder rule of the policy's
    product defines the folder name. Returns ``None`` when storage / the delta file is not configured
    or the delta file has no policies to validate: the workflow stops there.
    """
    storage_url = get_env_variable("AZURE_STORAGE_URL")
    data_container = get_env_variable("AZURE_DATA_INGESTION_CONTAINER")
    uw_root = str(get_env_variable("ACCUFILE_UW_ROOT_FOLDER") or "").strip("/")
    delta_path = request.delta_path

    # Nothing to work with: stop the workflow.
    if not storage_url or not data_container or not delta_path:
        log_event(
            level="error",
            message="folder discovery skipped: storage or delta file not configured",
            output_data={"storage_url": bool(storage_url), "data_container": data_container, "delta_path": delta_path},
        )
        return None

    blob_client = BlobService(storage_url)
    delta = load_delta(delta_path, blob_client)
    if not delta.to_validate:
        log_event(
            level="error",
            message="folder discovery skipped: no policies to validate",
            output_data={"delta_path": delta_path, "skipped": len(delta.skipped), "closed_policies": len(delta.closed_policies)},
        )
        return None

    policies = build_policies(delta, repository)
    rules_by_product: dict[str, list[Rule]] = {}
    for policy in policies:
        if policy.failed_level is not None:
            continue
        product = policy.product.strip().lower()
        if product not in rules_by_product:
            selected = rules.select(product=product, level=LEVEL)
            if not selected:
                raise ValueError(f"No active Level 1 rules for product '{policy.product}'")
            if len({rule.rule_id for rule in selected}) != len(selected):
                raise ValueError(f"Duplicate Level 1 rule ID for product '{policy.product}'")
            for rule in selected:
                if (
                    (rule.rule_type, rule.document_type) != FOLDER_RULE
                    or rule.field_name != "{insured_folder}"
                    or rule.parent_rule_id is not None
                ):
                    raise ValueError(f"Unsupported Level 1 rule '{rule.rule_id}': {rule.rule_type}/{rule.document_type}")
                if not rule.match_keywords or any(
                    not keyword.strip() or any(char in keyword.replace("{insured_name}", "") for char in "{}/\\")
                    for keyword in rule.match_keywords
                ):
                    raise ValueError(f"Invalid folder keywords for rule '{rule.rule_id}'")
            rules_by_product[product] = selected
    folders = blob_client.list_folders(container_name=data_container, folder_name=uw_root)
    # TODO: remove - no underwriting folders in blob yet: use the local synthetic copy.
    local_root = LOCAL_DATA / data_container
    use_local = not folders and (local_root / uw_root).is_dir()
    if use_local:
        folders = sorted(path.name for path in (local_root / uw_root).iterdir() if path.is_dir())
        log_event(
            level="warning",
            message="underwriting folders not found in blob; using local data",
            output_data={"path": str(local_root / uw_root), "folders": len(folders)},
        )
    matched = match_folders(policies, folders, rules_by_product)

    for policy in policies:
        if policy.failed_level is not None:
            continue
        applicable_rules = rules_by_product[policy.product.strip().lower()]
        rule_id = applicable_rules[0].rule_id
        folder = matched.get(policy.policy_number)
        if not folder:
            _fail(
                    policy,
                    f"Underwriting folder not found for insured '{policy.insured_name}' "
                    "(no exact, normalised, fuzzy or LLM match).",
                    rule_id,
                )
            continue
        policy.folder_path = f"{uw_root}/{folder}" if uw_root else folder
        if policy.match_method != InsuredRootFolderMatch.EXACT:
            _fail(
                policy,
                f"Folder name '{folder}' does not exactly match insured '{policy.insured_name}' "
                f"(found by {policy.match_method} match); rename the folder or correct the insured name.",
                rule_id,
            )
            continue
        for rule in applicable_rules:
            if folder not in _expected_names(rule, policy):
                _fail(policy, f"Folder '{folder}' does not match the names allowed by rule '{rule.rule_id}'.", rule.rule_id)
        if policy.failed_level is not None:
            continue
        
        if use_local:
            folder_dir = local_root / policy.folder_path
            items = [
                {
                    "path": file.relative_to(local_root).as_posix(),
                    "relative_path": file.relative_to(folder_dir).as_posix(),
                    "size_bytes": file.stat().st_size,
                    "last_modified": datetime.fromtimestamp(file.stat().st_mtime, timezone.utc).isoformat(),
                    "fingerprint": hashlib.md5(file.read_bytes(), usedforsecurity=False).hexdigest(),
                }
                for file in sorted(folder_dir.rglob("*"))
                if file.is_file()
            ]
        else:
            items = blob_client.list_blobs(container_name=data_container, folder_name=policy.folder_path)
        policy.inventory_source = "local" if use_local else "blob"
        policy.inventory = [FolderFile.model_validate(item) for item in items]

    # Multi-policy insureds (BRD Appendix C): one folder must not be assumed to cover every policy.
    shared = Counter(p.folder_path for p in policies if p.folder_path)
    for policy in policies:
        if policy.failed_level is None and shared.get(policy.folder_path, 0) > 1:
            _fail(
                policy,
                f"Folder '{policy.folder_path}' is shared by {shared[policy.folder_path]} policies in this batch; "
                "policy association needs confirmation.",
            )

    found = sum(p.folder_path is not None for p in policies)
    log_event(
        level="info",
        message="underwriting folders discovered",
        output_data={
            "policies": len(policies),
            "skipped": len(delta.skipped),
            "closed_policies": len(delta.closed_policies),
            "by_reason": {reason: len(numbers) for reason, numbers in delta.reason.items()},
            "folders_found": found,
            "folders_missing": len(policies) - found,
            "level_1_failed": sum(p.failed_level == LEVEL for p in policies),
            "by_method": dict(Counter(str(p.match_method) for p in policies if p.match_method)),
            "files": sum(len(p.inventory) for p in policies),
        },
    )
    return request.model_copy(update={"policies": policies})
