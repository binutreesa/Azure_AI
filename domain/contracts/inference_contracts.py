"""Pydantic models for LLM outputs, sent as the structured-output response schema.

Field descriptions are part of the schema the model sees: keep them precise.
"""

from pydantic import BaseModel, Field


class FolderMatch(BaseModel):
    """LLM match of one insured to an underwriting folder (``folder`` None: no match)."""

    policy_number: str = Field(description="policy_number of the insured, copied from the input.")
    folder: str | None = Field(
        description="One of this insured's candidate folder names, copied exactly; null when none is the same organisation.",
    )
    confidence: float = Field(ge=0, le=1, description="Confidence that the folder belongs to the insured, 0 to 1.")
    reason: str = Field(description="One short sentence explaining the decision.")


class FolderMatchResponse(BaseModel):
    """Reply of the ``folder_matching`` prompt: one entry per input policy."""

    matches: list[FolderMatch]


class DocumentCandidate(BaseModel):
    filename: str = Field(description="Candidate filename, copied exactly from the input.")
    confidence: float = Field(ge=0, le=1, description="Confidence the file has the requested type, from 0 to 1.")


class DocumentMatchSuggestion(BaseModel):
    request_id: str = Field(description="Request ID copied from the input.")
    candidates: list[DocumentCandidate] = Field(description="All candidate files plausibly matching the requested type.")


class DocumentMatchResponse(BaseModel):
    matches: list[DocumentMatchSuggestion]

