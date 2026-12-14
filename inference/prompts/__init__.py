"""Versioned prompts: ``<name>/<version>.yaml`` (e.g. ``folder_matching/v1.yaml``).

A published version is never edited: a change is a new file (``v2.yaml``) and the caller switches
to it, so every LLM result can be traced to the exact prompt (``prompt_version`` in the logs).
"""

from pathlib import Path

import yaml
from pydantic import BaseModel, ConfigDict

PROMPTS_DIR = Path(__file__).resolve().parent


class Prompt(BaseModel):
    model_config = ConfigDict(extra="forbid")

    name: str
    version: str
    description: str = ""
    temperature: float = 0
    max_completion_tokens: int = 4096
    system: str

    @property
    def id(self) -> str:
        """``<name>/<version>``, logged as ``prompt_version``."""
        return f"{self.name}/{self.version}"


def load_prompt(name: str, version: str) -> Prompt:
    data = yaml.safe_load((PROMPTS_DIR / name / f"{version}.yaml").read_text(encoding="utf-8"))
    return Prompt.model_validate({**data, "name": name, "version": version})

