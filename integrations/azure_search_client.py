"""Azure AI Search queries.

Authenticates with the pod's managed identity (``DefaultAzureCredential``); the identity needs
``Search Index Data Reader`` on the search service.
"""

from azure.identity import DefaultAzureCredential
from azure.search.documents import SearchClient
from azure.search.documents.models import VectorizedQuery


class SearchService:
    def __init__(self, endpoint: str, index_name: str):
        if not endpoint or not index_name:
            raise ValueError("SearchService requires an endpoint and an index name.")
        self._client = SearchClient(endpoint=endpoint, index_name=index_name, credential=DefaultAzureCredential())

    def filter_documents(self, odata_filter: str) -> list[dict]:
        """Exact (OData filter) query: every document matching ``odata_filter``."""
        return [dict(doc) for doc in self._client.search(search_text="*", filter=odata_filter)]

    def search_vectors(self, vector: list[float], *, limit: int = 2) -> list[dict]:
        """Return the nearest standards from the index's content vector."""
        query = VectorizedQuery(vector=vector, k_nearest_neighbors=limit, fields="content_vector")
        return [
            dict(doc) for doc in self._client.search(
                search_text=None, vector_queries=[query], select=["content"], top=limit,
            )
        ]
