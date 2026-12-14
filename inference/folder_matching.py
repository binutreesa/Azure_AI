"""Inference: underwriting folder matching (folder discovery, Level 1)."""

import json

from src.accufile.config.loader import get_env_variable
from src.accufile.domain.contracts.inference_contracts import FolderMatch, FolderMatchResponse
from src.accufile.inference.client import chat_completion
from src.accufile.inference.prompts import load_prompt
from src.accufile.telemetry.logging import log_event

PROMPT = load_prompt("folder_matching", "v1")


def match_insured_folders(requests: list[dict]) -> dict[str, FolderMatch]:
    """Bulk LLM match of insured names to underwriting folders (one call for the whole batch).

    ``requests``: ``[{"policy_number", "insured_name", "candidates": [folder names]}]``.
    Returns ``{policy_number: FolderMatch}``; a policy left out (or with ``folder`` None) means
    the LLM found no match. The caller checks that a suggested folder is one of that policy's candidates.
    """
    response = chat_completion(
        # Fixed instructions and rules (system message): v1.yaml.
        system_prompt=PROMPT.system,
        # This batch's data (user message): the still-unmatched insureds with their candidate folders.
        user_prompt=json.dumps({"insureds": requests}, ensure_ascii=False),
        response_format=FolderMatchResponse,
        temperature=PROMPT.temperature,
        max_completion_tokens=PROMPT.max_completion_tokens,
    )
    log_event(
        "LLM folder matching done",
        prompt_version=PROMPT.id,
        model_version=get_env_variable("LLM_MODEL"),
        output_data={"requests": len(requests), "matched": sum(m.folder is not None for m in response.matches)},
    )
    return {match.policy_number: match for match in response.matches}

