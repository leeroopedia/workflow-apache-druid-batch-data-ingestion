"""Step 3: Data Parsing – configure the input format and preview parsed columns.

Calls sampleForParser() to validate that the selected format can parse
the source data and shows detected columns with their types.
"""

from __future__ import annotations

import logging

from src.models.ingestion_spec import IngestionSpec
from src.steps.base import PipelineStep, StepResult
from src.utils.cache import SampleCache

logger = logging.getLogger(__name__)


class DataParsingStep(PipelineStep):
    """Configure the data format parser and preview parsed data."""

    @property
    def name(self) -> str:
        return "Data Parsing"

    @property
    def step_number(self) -> int:
        return 3

    def execute(self, spec: IngestionSpec, cache: SampleCache) -> StepResult:
        fmt_type = spec.input_format.get("type", "unknown")
        logger.info("Step 3: Parsing data with format=%s", fmt_type)

        if self._sampler is None:
            logger.warning("No sampler client available, skipping parse preview")
            return StepResult(self.name)

        response = self._sampler.sample_for_parser(
            input_source=spec.input_source,
            input_format=spec.input_format,
        )

        # Update cache with parsed data
        cache.populate_from_response(response)

        logger.info(
            "Parsing successful: %d columns detected, %d parse errors",
            len(response.column_names),
            response.error_count,
        )

        return StepResult(
            step_name=self.name,
            sample_response=response,
            metadata={
                "format_type": fmt_type,
                "columns": response.column_names,
                "column_types": response.column_types,
                "parse_errors": response.error_count,
            },
        )

    def validate(self, spec: IngestionSpec) -> list[str]:
        errors: list[str] = []
        if not spec.input_format.get("type"):
            errors.append("Input format type is required")
        return errors
