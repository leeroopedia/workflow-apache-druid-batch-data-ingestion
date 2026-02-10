"""Step 6: Data Filtering – apply row-level filters to exclude unwanted data.

Calls sampleForFilter() to preview which sample rows pass or fail
the configured filter conditions.
"""

from __future__ import annotations

import logging

from src.models.ingestion_spec import IngestionSpec
from src.steps.base import PipelineStep, StepResult
from src.utils.cache import SampleCache

logger = logging.getLogger(__name__)


class DataFilterStep(PipelineStep):
    """Apply and preview row-level data filters."""

    @property
    def name(self) -> str:
        return "Data Filtering"

    @property
    def step_number(self) -> int:
        return 6

    def execute(self, spec: IngestionSpec, cache: SampleCache) -> StepResult:
        filter_spec = spec.filter
        logger.info("Step 6: Applying filter: %s", filter_spec.get("type") if filter_spec else "none")

        if not filter_spec:
            logger.info("No filter configured, skipping")
            return StepResult(self.name, metadata={"filter_applied": False})

        if self._sampler is None or not cache.is_populated:
            logger.warning("No sampler or cache, skipping filter preview")
            return StepResult(self.name)

        response = self._sampler.sample_for_filter(
            input_format=spec.input_format,
            timestamp_spec=spec.timestamp_spec,
            transforms=spec.transforms,
            filter_spec=filter_spec,
            cache_rows=cache.rows,
        )

        logger.info(
            "Filter results: %d rows read, %d rows passed",
            response.num_rows_read,
            response.num_rows_indexed,
        )

        return StepResult(
            step_name=self.name,
            sample_response=response,
            metadata={
                "filter_applied": True,
                "filter_type": filter_spec.get("type"),
                "rows_before": response.num_rows_read,
                "rows_after": response.num_rows_indexed,
            },
        )
