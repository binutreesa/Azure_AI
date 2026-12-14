"""Batch inference for unmatched document-presence rules."""

import json

from src.accufile.config.loader import get_env_variable
from src.accufile.domain.contracts.inference_contracts import DocumentMatchResponse
from src.accufile.inference.client import chat_completion
from src.accufile.inference.prompts import load_prompt
from src.accufile.telemetry.logging import log_event

PROMPT = load_prompt("file_matching", "v1")


def match_document_filenames(requests: list[dict]) -> DocumentMatchResponse:
    response = chat_completion(
        system_prompt=PROMPT.system,
        user_prompt=json.dumps({"requests": requests}, ensure_ascii=False),
        response_format=DocumentMatchResponse,
        temperature=PROMPT.temperature,
        max_completion_tokens=PROMPT.max_completion_tokens,
    )
    log_event(
        "LLM document matching done",
        prompt_version=PROMPT.id,
        model_version=get_env_variable("LLM_MODEL"),
        output_data={"requests": len(requests), "responses": len(response.matches)},
    )
    return response
