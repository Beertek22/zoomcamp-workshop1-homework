"""NYC taxi data pipeline using dlt REST API source.

API:
- Base URL: https://us-central1-dlthub-analytics.cloudfunctions.net/data_engineering_zoomcamp_api
- Data format: Paginated JSON (1,000 records per page)
- Pagination: Stop when an empty page is returned
"""

from __future__ import annotations

from typing import Optional

import dlt
from dlt.sources.rest_api import rest_api_resources
from dlt.sources.rest_api.typing import RESTAPIConfig


@dlt.source(name="nyc_taxi")
def nyc_taxi_rest_api_source(
    page_size: int = 1000,
    start_page: int = 1,
    maximum_page: Optional[int] = None,
):
    """A REST API source for NYC taxi trip records.

    Args:
        page_size: Requested page size (API returns 1,000 records/page by default).
        start_page: First page number (1-based).
        maximum_page: Optional hard cap for safety/debugging. If None, relies on empty-page stop.
    """

    config: RESTAPIConfig = {
        "client": {
            "base_url": "https://us-central1-dlthub-analytics.cloudfunctions.net/data_engineering_zoomcamp_api",
        },
        "resources": [
            {
                "name": "trips",
                "columns": {
                    # These fields are often null in the sample API responses; set types explicitly
                    # so they get materialized in the destination schema.
                    "rate_code": {"data_type": "bigint"},
                    "mta_tax": {"data_type": "double"},
                },
                "endpoint": {
                    "path": "",
                    "params": {"page": start_page, "page_size": page_size},
                    "paginator": {
                        "type": "page_number",
                        "page_param": "page",
                        "base_page": start_page,
                        # API returns a bare list without total-pages metadata.
                        # We rely on the empty-page stop condition instead.
                        "total_path": None,
                        "maximum_page": maximum_page,
                        "stop_after_empty_page": True,
                    },
                },
            }
        ],
    }

    yield from rest_api_resources(config)


taxi_pipeline = dlt.pipeline(
    pipeline_name="taxi_pipeline",
    destination="duckdb",
    progress="log",
)


if __name__ == "__main__":
    load_info = taxi_pipeline.run(nyc_taxi_rest_api_source())
    print(load_info)

