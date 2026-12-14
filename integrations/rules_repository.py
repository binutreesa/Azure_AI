"""Validation rules from the AI Search rules index."""

from src.accufile.config.loader import get_env_variable
from src.accufile.domain.models.rule import Rule, RuleSet
from src.accufile.integrations.azure_search_client import SearchService
from src.accufile.telemetry.logging import log_event

DEFAULT_RULES_VERSION = "v2"


def load_rules() -> RuleSet:
    """Active rules of the configured version, in one query: call once per run, then filter in memory."""
    endpoint = get_env_variable("AZURE_SEARCH_ENDPOINT")
    index = get_env_variable("AZURE_SEARCH_RULES_INDEX", "accufile-rules-index")
    version = get_env_variable("AZURE_SEARCH_RULES_VERSION", DEFAULT_RULES_VERSION)
    if not endpoint:
        raise RuntimeError("AZURE_SEARCH_ENDPOINT is not configured; validation rules cannot be loaded.")

    escaped_version = str(version).replace("'", "''")
    documents = SearchService(endpoint, index).filter_documents(f"active eq true and version eq '{escaped_version}'")
    rules = RuleSet(sorted((Rule.model_validate(doc) for doc in documents), key=lambda r: (r.validation_level, r.rule_id)))
    if not rules.rules:
        raise RuntimeError(f"No active validation rules (version {version}) in index '{index}'.")
    log_event("validation rules loaded", output_data={"index": index, "version": version, "rules": len(rules.rules)})
    return rules
