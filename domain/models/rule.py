"""Validation rule as stored in the AI Search rules index (``accufile-rules-index``)."""

from pydantic import BaseModel, ConfigDict, Field


class Rule(BaseModel):
    model_config = ConfigDict(extra="ignore")

    rule_id: str  # e.g. STR-01, DOC-02
    rule_type: str  # structure | document_presence
    document_type: str  # e.g. insured_folder, year_folder, quote
    validation_level: int
    applicable_products: list[str] = Field(default_factory=list)
    # Path template, e.g. ``{insured_folder}/{year_folder}``.
    field_name: str | None = None
    # Accepted names / tokens; ``{insured_name}`` is replaced by the policy's insured name.
    match_keywords: list[str] = Field(default_factory=list)
    parent_rule_id: str | None = None
    version: str | None = None


class RuleSet:
    """All active rules of one version, loaded once per File Validator run and filtered per step."""

    def __init__(self, rules: list[Rule]):
        self.rules = rules

    def select(self, *, product: str | None, rule_type: str | None = None, level: int | None = None) -> list[Rule]:
        wanted = (product or "").strip().lower()
        if not wanted:
            return []
        return [
            rule
            for rule in self.rules
            if (rule_type is None or rule.rule_type == rule_type)
            and (level is None or rule.validation_level == level)
            and bool({wanted, "*", "all"} & {name.strip().lower() for name in rule.applicable_products})
        ]

    def get(self, *, product: str | None, rule_type: str, document_type: str) -> Rule | None:
        return next((r for r in self.select(product=product, rule_type=rule_type) if r.document_type == document_type), None)
