"""dlt pipeline for NYC Taxi data using the REST API source."""

import dlt
from dlt.sources.rest_api import rest_api_source


@dlt.source
def ny_taxi_source():
    """Load NYC Taxi ride data from the Data Engineering Zoomcamp API.

    Paginates through all pages (1,000 records per page) and stops
    automatically when the API returns an empty page.
    """
    return rest_api_source(
        {
            "client": {
                "base_url": "https://us-central1-dlthub-analytics.cloudfunctions.net/data_engineering_zoomcamp_api",
            },
            "resources": [
                {
                    "name": "rides",
                    "endpoint": {
                        "path": "",
                        "paginator": {
                            "type": "page_number",
                            "page_param": "page",
                            "base_page": 1,
                            "total_path": None,
                            "stop_after_empty_page": True,
                        },
                    },
                }
            ],
        }
    )


pipeline = dlt.pipeline(
    pipeline_name="taxi_pipeline",
    destination="duckdb",
    dataset_name="ny_taxi_data",
)


if __name__ == "__main__":
    load_info = pipeline.run(ny_taxi_source())
    print(load_info)  # noqa: T201
