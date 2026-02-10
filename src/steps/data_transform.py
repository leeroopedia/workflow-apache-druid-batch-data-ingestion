"""Step 5: Data Transformation – apply expression-based column transforms.

Calls sampleForTransform() to preview the results of user-defined
Druid expression transforms on the sample data.
"""

from __future__ import annotations

import logging

from src.models.ingestion_spec import IngestionSpec
from src.steps.base import PipelineStep, StepResult
from src.utils.cache import SampleCache

logger = logging.getLogger(__name__)


class DataTransformStep(PipelineStep):
    """Apply and preview column transformations using Druid expressions."""

    @property
    def name(self) -> str:
        return "Data Transformation"

    @property
    def step_number(self) -> int:
        return 5

    def execute(self, spec: IngestionSpec, cache: SampleCache) -> StepResult:
        transforms = spec.transforms
        logger.info("Step 5: Applying %d transforms", len(transforms))

        if not transforms:
            logger.info("No transforms configured, skipping")
            return StepResult(self.name, metadata={"transforms_applied": 0})

        if self._sampler is None or not cache.is_populated:
            logger.warning("No sampler or cache, skipping transform preview")
            return StepResult(self.name)

        response = self._sampler.sample_for_transform(
            input_format=spec.input_format,
            timestamp_spec=spec.timestamp_spec,
            transforms=transforms,
            cache_rows=cache.rows,
        )

        transform_names = [t.get("name", "") for t in transforms]
        logger.info("Transforms applied: %s", ", ".join(transform_names))

        return StepResult(
            step_name=self.name,
            sample_response=response,
            metadata={
                "transforms_applied": len(transforms),
                "transform_columns": transform_names,
            },
        )
