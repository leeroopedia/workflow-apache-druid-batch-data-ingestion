"""Step 4: Timestamp Configuration – select and validate the primary time column.

Calls sampleForTimestamp() to verify that the selected timestamp column
and format pattern correctly parse time values across all sample rows.
"""

from __future__ import annotations

import logging

from src.models.ingestion_spec import IngestionSpec
from src.steps.base import PipelineStep, StepResult
from src.utils.cache import SampleCache

logger = logging.getLogger(__name__)


class TimestampConfigStep(PipelineStep):
    """Configure the primary timestamp column and format."""

    @property
    def name(self) -> str:
        return "Timestamp Configuration"

    @property
    def step_number(self) -> int:
        return 4

    def execute(self, spec: IngestionSpec, cache: SampleCache) -> StepResult:
        ts_col = spec.timestamp_spec.get("column", "__time")
        ts_fmt = spec.timestamp_spec.get("format", "auto")
        logger.info("Step 4: Configuring timestamp column=%s, format=%s", ts_col, ts_fmt)

        if self._sampler is None or not cache.is_populated:
            logger.warning("No sampler or cache, skipping timestamp preview")
            return StepResult(self.name)

        response = self._sampler.sample_for_timestamp(
            input_format=spec.input_format,
            timestamp_spec=spec.timestamp_spec,
            cache_rows=cache.rows,
        )

        # Check for time parse failures
        time_errors = 0
        for entry in response.data:
            if entry.parsed and entry.parsed.get("__time") is None:
                time_errors += 1

        logger.info(
            "Timestamp configuration: %d rows parsed, %d time parse failures",
            len(response.data),
            time_errors,
        )

        return StepResult(
            step_name=self.name,
            sample_response=response,
            metadata={
                "timestamp_column": ts_col,
                "timestamp_format": ts_fmt,
                "time_parse_failures": time_errors,
            },
        )

    def validate(self, spec: IngestionSpec) -> list[str]:
        errors: list[str] = []
        if not spec.timestamp_spec.get("column"):
            errors.append("Timestamp column is required")
        return errors
