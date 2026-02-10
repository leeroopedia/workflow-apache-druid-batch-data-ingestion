"""Step 7: Schema Definition – configure dimensions, metrics, and rollup.

Calls sampleForSchema() to preview the final schema applied to sample data,
including auto-detected dimensions if no explicit schema is provided.
"""

from __future__ import annotations

import logging

from src.models.ingestion_spec import IngestionSpec
from src.steps.base import PipelineStep, StepResult
from src.utils.cache import SampleCache

logger = logging.getLogger(__name__)


class SchemaDefinitionStep(PipelineStep):
    """Configure the datasource schema with dimensions, metrics, and rollup settings."""

    @property
    def name(self) -> str:
        return "Schema Definition"

    @property
    def step_number(self) -> int:
        return 7

    def execute(self, spec: IngestionSpec, cache: SampleCache) -> StepResult:
        logger.info(
            "Step 7: Defining schema with %d dimensions, %d metrics, rollup=%s",
            len(spec.dimensions),
            len(spec.metrics_spec),
            spec.rollup,
        )

        if self._sampler is None or not cache.is_populated:
            logger.warning("No sampler or cache, skipping schema preview")
            return StepResult(self.name)

        response = self._sampler.sample_for_schema(
            input_format=spec.input_format,
            timestamp_spec=spec.timestamp_spec,
            transforms=spec.transforms,
            filter_spec=spec.filter,
            dimensions_spec=spec.dimensions_spec,
            metrics_spec=spec.metrics_spec,
            granularity_spec=spec.granularity_spec,
            cache_rows=cache.rows,
        )

        logger.info(
            "Schema preview: %d columns in output, %d rows indexed",
            len(response.column_names),
            response.num_rows_indexed,
        )

        return StepResult(
            step_name=self.name,
            sample_response=response,
            metadata={
                "dimensions_count": len(spec.dimensions),
                "metrics_count": len(spec.metrics_spec),
                "rollup_enabled": spec.rollup,
                "output_columns": response.column_names,
            },
        )
