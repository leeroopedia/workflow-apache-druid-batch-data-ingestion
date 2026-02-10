"""Step 2: Source Connection – validate data source connectivity and preview raw data.

Calls sampleForConnect() to test that the configured input source is reachable
and returns a preview of raw data rows.
"""

from __future__ import annotations

import logging
from typing import Any

from src.models.ingestion_spec import IngestionSpec
from src.steps.base import PipelineStep, StepResult
from src.utils.cache import SampleCache

logger = logging.getLogger(__name__)


class SourceConnectionStep(PipelineStep):
    """Test data source connectivity and retrieve a raw data preview."""

    @property
    def name(self) -> str:
        return "Source Connection"

    @property
    def step_number(self) -> int:
        return 2

    def execute(self, spec: IngestionSpec, cache: SampleCache) -> StepResult:
        logger.info("Step 2: Testing source connection for type=%s", spec.input_source.get("type"))

        if self._sampler is None:
            logger.warning("No sampler client available, skipping source connection preview")
            return StepResult(self.name)

        response = self._sampler.sample_for_connect(spec.input_source)

        # Cache rows for subsequent steps
        cache.populate_from_response(response)

        logger.info(
            "Source connection successful: %d rows sampled, %d columns detected",
            response.num_rows_read,
            len(response.column_names),
        )

        return StepResult(
            step_name=self.name,
            sample_response=response,
            metadata={
                "rows_sampled": response.num_rows_read,
                "columns_detected": response.column_names,
            },
        )

    def validate(self, spec: IngestionSpec) -> list[str]:
        errors: list[str] = []
        if not spec.input_source.get("type"):
            errors.append("Input source type is required")
        src_type = spec.input_source.get("type", "")
        if src_type in ("http", "s3", "google", "azure") and not spec.input_source.get("uris") and not spec.input_source.get("prefixes"):
            errors.append(f"Input source type '{src_type}' requires 'uris' or 'prefixes'")
        if src_type == "local" and not spec.input_source.get("baseDir"):
            errors.append("Local input source requires 'baseDir'")
        return errors
