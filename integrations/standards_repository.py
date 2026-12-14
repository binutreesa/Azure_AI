"""Retrieve standards guidance from the existing Azure AI Search vector index."""

from src.accufile.config.loader import get_env_variable
from src.accufile.inference.client import embed_text
from src.accufile.integrations.azure_search_client import SearchService


def retrieve_document_standards(document_type: str) -> list[str]:
    return _retrieve(f"file naming conventions for a {document_type}", document_type)


def retrieve_content_standards(document_type: str, field_name: str) -> list[str]:
    return _retrieve(f"requirements for {field_name.replace('_', ' ')} in {document_type}", document_type)


def _retrieve(query: str, document_type: str) -> list[str]:
    endpoint = get_env_variable("AZURE_SEARCH_ENDPOINT")
    index = get_env_variable("AZURE_SEARCH_STANDARDS_INDEX")
    if not endpoint or not index:
        raise RuntimeError("AZURE_SEARCH_ENDPOINT and AZURE_SEARCH_STANDARDS_INDEX are required for document matching.")
    vector = embed_text(query)
    documents = SearchService(endpoint, index).search_vectors(vector)
    contents = [doc.get("content") for doc in documents]
    if not contents or any(not isinstance(content, str) or not content.strip() for content in contents):
        raise RuntimeError(f"No usable standards returned for document type '{document_type}'.")
    return contents
