"""Chat-completion client for the Azure AI Foundry endpoint shared with ClaimsIndexing.

``LLM_ENDPOINT`` / ``LLM_MODEL`` per environment (settings.json). Authenticates with the pod's
managed / workload identity (``DefaultAzureCredential``, Cognitive Services scope), so no API key
is stored. The identity needs the ``Cognitive Services OpenAI User`` role on the Foundry resource.

Replies use structured outputs: the pydantic model is sent as the strict JSON response schema, so
the model can only answer in that shape, and the SDK validates the reply into the model.
"""

from typing import TypeVar

from azure.identity import DefaultAzureCredential, get_bearer_token_provider
from openai import OpenAI
from pydantic import BaseModel

from src.accufile.config.loader import get_env_variable

AAD_SCOPE = "https://cognitiveservices.azure.com/.default"
SEED = 42  # with temperature 0: repeatable answers for the same input

ResponseT = TypeVar("ResponseT", bound=BaseModel)

_token_provider = None


def _client(endpoint: str) -> OpenAI:
    global _token_provider
    if _token_provider is None:
        _token_provider = get_bearer_token_provider(
            DefaultAzureCredential(exclude_interactive_browser_credential=True), AAD_SCOPE
        )
    return OpenAI(base_url=endpoint, api_key=_token_provider())


def embed_text(text: str) -> list[float]:
    """Create a query embedding using the deployment used by the standards index."""
    endpoint = get_env_variable("EMBEDDING_ENDPOINT")
    model = get_env_variable("EMBEDDING_MODEL")
    if not endpoint or not model:
        raise RuntimeError("EMBEDDING_ENDPOINT and EMBEDDING_MODEL must be configured for standards search.")
    result = _client(endpoint).embeddings.create(model=model, input=text)
    if len(result.data) != 1 or not result.data[0].embedding:
        raise RuntimeError("Embedding service returned no query embedding.")
    return result.data[0].embedding


def chat_completion(
    *,
    system_prompt: str,
    user_prompt: str,
    response_format: type[ResponseT],
    temperature: float = 0,
    max_completion_tokens: int = 4096,
) -> ResponseT:
    """One chat completion with ``LLM_MODEL``; returns the reply parsed into ``response_format``.

    ``system_prompt``: the fixed instructions and rules (from the versioned prompt file).
    ``user_prompt``: the data for this call. Kept separate so data can never override the rules.
    """
    endpoint = get_env_variable("LLM_ENDPOINT")
    model = get_env_variable("LLM_MODEL")
    if not endpoint or not model:
        raise RuntimeError("LLM_ENDPOINT and LLM_MODEL must be configured.")
    client = _client(endpoint)
    response = client.chat.completions.parse(
        model=model,
        temperature=temperature,
        seed=SEED,
        max_completion_tokens=max_completion_tokens,
        response_format=response_format,
        messages=[
            {"role": "system", "content": system_prompt},
            {"role": "user", "content": user_prompt},
        ],
    )
    message = response.choices[0].message
    if message.parsed is None:
        # Content-filter refusal or a cut-off reply (finish_reason "length").
        raise RuntimeError(
            f"LLM returned no {response_format.__name__}: "
            f"finish_reason={response.choices[0].finish_reason}, refusal={message.refusal!r}"
        )
    return message.parsed

