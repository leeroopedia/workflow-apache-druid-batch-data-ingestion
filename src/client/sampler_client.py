"""Client for the Druid Sampler API (/druid/indexer/v1/sampler).

The sampler API provides data preview capabilities at each step of the
ingestion wizard. It accepts a partial ingestion spec plus a sampler config,
returning a preview of how data will be ingested.

Reference: https://druid.apache.org/docs/latest/api-reference/data-ingestion-api#sampler
"""

from __future__ import annotations

import json
import logging
from typing import Any, Optional

from src.client.druid_client import DruidClient
from src.models.sample_response import SampleResponse

logger = logging.getLogger(__name__)

SAMPLER_ENDPOINT = "/druid/indexer/v1/sampler"

DEFAULT_SAMPLER_CONFIG = {
    "numRows": 500,
    "timeoutMs": 15000,
}

# Input format that captures the entire raw line, used for initial connection sampling
WHOLE_ROW_INPUT_FORMAT = {
    "type": "regex",
    "pattern": "([\\s\\S]*)",
    "listDelimiter": "56616469-6de2-9da4-efb8-8f416e6e6965",
    "columns": ["raw"],
}

# Placeholder timestamp spec used when we want to detect columns without parsing time
PLACEHOLDER_TIMESTAMP_SPEC = {
    "column": "!!!_no_such_column_!!!",
    "missingValue": "1970-01-01T00:00:00Z",
}

# Detection-mode timestamp spec for auto-detecting time columns
DETECTION_TIMESTAMP_SPEC = {
    "column": "__time",
    "format": "auto",
}


class SamplerClient:
    """Client for interacting with the Druid Sampler API.

    Provides methods corresponding to each sampling phase:
    connect, parse, timestamp, transform, filter, and schema.

    Args:
        druid_client: An initialized DruidClient instance.
        num_rows: Number of sample rows to request (default 500).
    """

    def __init__(self, druid_client: DruidClient, num_rows: int = 500) -> None:
        self._client = druid_client
        self._sampler_config = {**DEFAULT_SAMPLER_CONFIG, "numRows": num_rows}

    def _post_sampler(
        self,
        sample_spec: dict[str, Any],
        phase: str,
    ) -> SampleResponse:
        """Send a sample spec to the sampler API.

        Args:
            sample_spec: The complete sample spec (ingestion spec + samplerConfig).
            phase: Descriptive phase name for the query parameter and logging.

        Returns:
            Parsed SampleResponse.
        """
        url = f"{SAMPLER_ENDPOINT}?for={phase}"
        logger.info("Sampling for phase: %s", phase)
        logger.debug("Sample spec: %s", json.dumps(sample_spec, indent=2)[:2000])
        raw = self._client.post(url, sample_spec)
        response = SampleResponse.from_dict(raw)
        logger.info(
            "Sample response for %s: %d rows read, %d indexed, %d columns",
            phase,
            response.num_rows_read,
            response.num_rows_indexed,
            len(response.column_names),
        )
        return response

    def sample_for_connect(
        self,
        input_source: dict[str, Any],
        input_format: Optional[dict[str, Any]] = None,
    ) -> SampleResponse:
        """Step 2: Sample raw data from the configured input source.

        Tests connectivity and retrieves a preview of raw data rows.

        Args:
            input_source: Druid inputSource spec (e.g., {"type": "http", "uris": [...]}).
            input_format: Optional inputFormat. If omitted, uses whole-row regex capture.

        Returns:
            SampleResponse with raw data preview.
        """
        spec = {
            "type": "index_parallel",
            "spec": {
                "ioConfig": {
                    "type": "index_parallel",
                    "inputSource": input_source,
                    "inputFormat": input_format or WHOLE_ROW_INPUT_FORMAT,
                },
                "dataSchema": {
                    "dataSource": "sampler",
                    "timestampSpec": PLACEHOLDER_TIMESTAMP_SPEC,
                    "dimensionsSpec": {},
                    "granularitySpec": {
                        "rollup": False,
                    },
                },
            },
            "samplerConfig": self._sampler_config,
        }
        return self._post_sampler(spec, "connect")

    def sample_for_parser(
        self,
        input_source: dict[str, Any],
        input_format: dict[str, Any],
    ) -> SampleResponse:
        """Step 3: Sample data with the configured parser/input format.

        Validates that the selected format can parse the source data and
        shows detected columns with their types.

        Args:
            input_source: Druid inputSource spec.
            input_format: Druid inputFormat spec (e.g., {"type": "json"}).

        Returns:
            SampleResponse with parsed columns and values.
        """
        spec = {
            "type": "index_parallel",
            "spec": {
                "ioConfig": {
                    "type": "index_parallel",
                    "inputSource": input_source,
                    "inputFormat": input_format,
                },
                "dataSchema": {
                    "dataSource": "sampler",
                    "timestampSpec": DETECTION_TIMESTAMP_SPEC,
                    "dimensionsSpec": {},
                    "granularitySpec": {
                        "rollup": False,
                    },
                },
            },
            "samplerConfig": self._sampler_config,
        }
        return self._post_sampler(spec, "parser")

    def sample_for_timestamp(
        self,
        input_format: dict[str, Any],
        timestamp_spec: dict[str, Any],
        cache_rows: list[dict[str, Any]],
    ) -> SampleResponse:
        """Step 4: Sample data with timestamp extraction.

        Uses cached rows (as inline JSON) to avoid re-reading the source.

        Args:
            input_format: Druid inputFormat spec.
            timestamp_spec: Druid timestampSpec (column + format).
            cache_rows: Cached rows from the connect/parser step.

        Returns:
            SampleResponse with __time column populated.
        """
        inline_source = self._make_inline_source(cache_rows)
        spec = {
            "type": "index_parallel",
            "spec": {
                "ioConfig": {
                    "type": "index_parallel",
                    "inputSource": inline_source,
                    "inputFormat": {"type": "json", "keepNullColumns": True},
                },
                "dataSchema": {
                    "dataSource": "sampler",
                    "timestampSpec": timestamp_spec,
                    "dimensionsSpec": {},
                    "granularitySpec": {
                        "rollup": False,
                    },
                },
            },
            "samplerConfig": self._sampler_config,
        }
        return self._post_sampler(spec, "timestamp")

    def sample_for_transform(
        self,
        input_format: dict[str, Any],
        timestamp_spec: dict[str, Any],
        transforms: list[dict[str, Any]],
        cache_rows: list[dict[str, Any]],
    ) -> SampleResponse:
        """Step 5: Sample data with transformations applied.

        Args:
            input_format: Druid inputFormat spec.
            timestamp_spec: Druid timestampSpec.
            transforms: List of transform specs ({"type": "expression", "name": ..., "expression": ...}).
            cache_rows: Cached rows from previous steps.

        Returns:
            SampleResponse with transformed columns added.
        """
        inline_source = self._make_inline_source(cache_rows)
        spec = {
            "type": "index_parallel",
            "spec": {
                "ioConfig": {
                    "type": "index_parallel",
                    "inputSource": inline_source,
                    "inputFormat": {"type": "json", "keepNullColumns": True},
                },
                "dataSchema": {
                    "dataSource": "sampler",
                    "timestampSpec": timestamp_spec,
                    "transformSpec": {"transforms": transforms},
                    "dimensionsSpec": {},
                    "granularitySpec": {
                        "rollup": False,
                    },
                },
            },
            "samplerConfig": self._sampler_config,
        }
        return self._post_sampler(spec, "transform")

    def sample_for_filter(
        self,
        input_format: dict[str, Any],
        timestamp_spec: dict[str, Any],
        transforms: list[dict[str, Any]],
        filter_spec: Optional[dict[str, Any]],
        cache_rows: list[dict[str, Any]],
    ) -> SampleResponse:
        """Step 6: Sample data with filters applied.

        Args:
            input_format: Druid inputFormat spec.
            timestamp_spec: Druid timestampSpec.
            transforms: List of transform specs.
            filter_spec: Druid filter spec (e.g., {"type": "selector", "dimension": ..., "value": ...}).
            cache_rows: Cached rows from previous steps.

        Returns:
            SampleResponse showing which rows pass the filter.
        """
        inline_source = self._make_inline_source(cache_rows)
        transform_spec: dict[str, Any] = {"transforms": transforms}
        if filter_spec:
            transform_spec["filter"] = filter_spec
        spec = {
            "type": "index_parallel",
            "spec": {
                "ioConfig": {
                    "type": "index_parallel",
                    "inputSource": inline_source,
                    "inputFormat": {"type": "json", "keepNullColumns": True},
                },
                "dataSchema": {
                    "dataSource": "sampler",
                    "timestampSpec": timestamp_spec,
                    "transformSpec": transform_spec,
                    "dimensionsSpec": {},
                    "granularitySpec": {
                        "rollup": False,
                    },
                },
            },
            "samplerConfig": self._sampler_config,
        }
        return self._post_sampler(spec, "filter")

    def sample_for_schema(
        self,
        input_format: dict[str, Any],
        timestamp_spec: dict[str, Any],
        transforms: list[dict[str, Any]],
        filter_spec: Optional[dict[str, Any]],
        dimensions_spec: dict[str, Any],
        metrics_spec: list[dict[str, Any]],
        granularity_spec: dict[str, Any],
        cache_rows: list[dict[str, Any]],
    ) -> SampleResponse:
        """Step 7: Sample data with the complete schema applied.

        This is the final preview before configuring partitioning and tuning.

        Args:
            input_format: Druid inputFormat spec.
            timestamp_spec: Druid timestampSpec.
            transforms: List of transform specs.
            filter_spec: Optional filter spec.
            dimensions_spec: Druid dimensionsSpec ({"dimensions": [...]}).
            metrics_spec: Druid metricsSpec list.
            granularity_spec: Druid granularitySpec.
            cache_rows: Cached rows from previous steps.

        Returns:
            SampleResponse with the final schema applied to all rows.
        """
        inline_source = self._make_inline_source(cache_rows)
        transform_spec: dict[str, Any] = {"transforms": transforms}
        if filter_spec:
            transform_spec["filter"] = filter_spec
        spec = {
            "type": "index_parallel",
            "spec": {
                "ioConfig": {
                    "type": "index_parallel",
                    "inputSource": inline_source,
                    "inputFormat": {"type": "json", "keepNullColumns": True},
                },
                "dataSchema": {
                    "dataSource": "sampler",
                    "timestampSpec": timestamp_spec,
                    "transformSpec": transform_spec,
                    "dimensionsSpec": dimensions_spec,
                    "metricsSpec": metrics_spec,
                    "granularitySpec": granularity_spec,
                },
            },
            "samplerConfig": self._sampler_config,
        }
        return self._post_sampler(spec, "schema")

    @staticmethod
    def _make_inline_source(cache_rows: list[dict[str, Any]]) -> dict[str, Any]:
        """Convert cached rows into an inline JSON input source.

        This matches the Druid web console's applyCache() behavior:
        cached rows are serialized as newline-delimited JSON and sent as
        an inline data source, avoiding the need to re-read the original source.

        Args:
            cache_rows: List of row dicts to inline.

        Returns:
            Druid inputSource spec of type "inline".
        """
        data_str = "\n".join(json.dumps(row) for row in cache_rows)
        return {"type": "inline", "data": data_str}
