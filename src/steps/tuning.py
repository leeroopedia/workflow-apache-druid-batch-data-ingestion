"""Step 9: Tuning Parameters – configure ingestion performance settings.

This is a configuration-only step (no sampler API call). It sets memory
limits, concurrency, and other performance-related tuning parameters.
"""

from __future__ import annotations

import logging

from src.models.ingestion_spec import IngestionSpec
from src.steps.base import PipelineStep, StepResult
from src.utils.cache import SampleCache

logger = logging.getLogger(__name__)


class TuningStep(PipelineStep):
    """Configure performance tuning parameters for the ingestion task."""

    @property
    def name(self) -> str:
        return "Tuning Parameters"

    @property
    def step_number(self) -> int:
        return 9

    def execute(self, spec: IngestionSpec, cache: SampleCache) -> StepResult:
        tuning = spec.tuning_config
        logger.info("Step 9: Tuning parameters configured: %s", list(tuning.keys()))

        return StepResult(
            step_name=self.name,
            metadata={
                "tuning_keys": list(tuning.keys()),
                "max_rows_in_memory": tuning.get("maxRowsInMemory"),
                "max_num_concurrent_sub_tasks": tuning.get("maxNumConcurrentSubTasks"),
            },
        )

    def validate(self, spec: IngestionSpec) -> list[str]:
        errors: list[str] = []
        tuning = spec.tuning_config
        max_mem = tuning.get("maxRowsInMemory")
        if max_mem is not None and max_mem <= 0:
            errors.append("maxRowsInMemory must be positive")
        max_concurrent = tuning.get("maxNumConcurrentSubTasks")
        if max_concurrent is not None and max_concurrent <= 0:
            errors.append("maxNumConcurrentSubTasks must be positive")
        return errors
