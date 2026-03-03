"""dlt pipeline to ingest data from the Open Library REST API."""

import dlt
from dlt.sources.rest_api import rest_api_resources
from dlt.sources.rest_api.typing import RESTAPIConfig


@dlt.source
def open_library_rest_api_source(
    bibkeys: str = "ISBN:0451526538,ISBN:9780743273565,ISBN:0743273567",
):
    """Load books from the Open Library /api/books endpoint.

    Args:
        bibkeys: Comma-separated list of book identifiers in the form
                 TYPE:VALUE, e.g. "ISBN:0451526538,OLID:OL7353617M".
                 Supported types: ISBN, OCLC, LCCN, OLID.
    """
    config: RESTAPIConfig = {
        "client": {
            "base_url": "https://openlibrary.org/",
            # No authentication required for public read access.
        },
        "resources": [
            {
                "name": "books",
                "endpoint": {
                    "path": "api/books",
                    "params": {
                        "bibkeys": bibkeys,
                        "format": "json",
                        # "data" returns rich metadata: title, authors,
                        # identifiers, subjects, publishers, cover URLs, etc.
                        "jscmd": "data",
                    },
                    # The response is a dict keyed by bibkey.
                    # "$.*" selects all values, yielding one record per book.
                    "data_selector": "$.*",
                },
            }
        ],
    }

    yield from rest_api_resources(config)


pipeline = dlt.pipeline(
    pipeline_name="open_library_pipeline",
    destination="duckdb",
    # Drop state and data on every run while iterating on the pipeline.
    # Remove this argument once you are satisfied with the schema.
    refresh="drop_sources",
    progress="log",
)


if __name__ == "__main__":
    load_info = pipeline.run(open_library_rest_api_source())
    print(load_info)  # noqa: T201
