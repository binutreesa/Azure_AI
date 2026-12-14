"""Score findings using ordered YAML conditions; the first matching condition wins."""

from pathlib import Path

import yaml
from pydantic import BaseModel, ConfigDict, Field, model_validator

from src.accufile.domain.contracts.workflow_contracts import FileValidatorRequest
from src.accufile.domain.models.enums import PolicyStatus, Severity
from src.accufile.domain.models.rule import RuleSet

CONFIG = Path(__file__).with_name("severity_conditions.yaml")


class Condition(BaseModel):
    model_config = ConfigDict(extra="forbid")

    severity: Severity
    failed_level: int | None = Field(default=None, ge=1, le=4)
    document_type: str | None = Field(default=None, min_length=1)
    review_required: bool | None = None

    @model_validator(mode="after")
    def check_condition(self):
        if self.failed_level is None and self.review_required is None:
            raise ValueError("A severity condition must specify failed_level or review_required")
        if self.document_type is not None and self.failed_level != 3:
            raise ValueError("document_type requires failed_level 3")
        return self


class SeverityConfig(BaseModel):
    model_config = ConfigDict(extra="forbid")
    conditions: list[Condition] = Field(min_length=1)


def score(request: FileValidatorRequest, rules: RuleSet, config_path: Path = CONFIG) -> FileValidatorRequest:
    config = SeverityConfig.model_validate(yaml.safe_load(config_path.read_text(encoding="utf-8")))
    for policy in request.policies:
        failed_types: set[str] = set()
        if policy.failed_level == 3:
            by_id = {rule.rule_id: rule for rule in rules.select(product=policy.product, level=3)}
            for finding in policy.findings:
                if finding.level == 3:
                    rule = by_id.get(finding.rule_id)
                    if rule is None:
                        raise ValueError(f"No Level 3 rule for finding '{finding.rule_id}'")
                    failed_types.add(rule.document_type)
            if not failed_types:
                raise ValueError(f"Level 3 failure has no findings for policy '{policy.policy_number}'")
        policy.severity = None
        for condition in config.conditions:
            if condition.failed_level is None and policy.failed_level is not None:
                continue
            if condition.failed_level is not None and condition.failed_level != policy.failed_level:
                continue
            if condition.document_type is not None and condition.document_type not in failed_types:
                continue
            if condition.review_required is not None and condition.review_required != policy.review_required:
                continue
            policy.severity = condition.severity
            break
        if policy.failed_level is not None and policy.severity is None:
            raise ValueError(f"No severity condition matched policy '{policy.policy_number}'")
        policy.status = PolicyStatus.IN_REVIEW if policy.severity else PolicyStatus.COMPLETE
    return request
