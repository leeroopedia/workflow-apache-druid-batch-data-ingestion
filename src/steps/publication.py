"""Step 10: Publication Settings – set datasource name and append/overwrite mode.

This is a configuration-only step (no sampler API call). It sets the
target datasource name and whether to append to or overwrite existing data.
"""

from __future__ import annotations

import logging

from src.models.ingestion_spec import IngestionSpec
from src.steps.base import PipelineStep, StepResult
from src.utils.cache import SampleCache

logger = logging.getLogger(__name__)


class PublicationStep(PipelineStep):
    """Configure the target datasource name and append/overwrite mode."""

    @property
    def name(self) -> str:
        return "Publication Settings"

    @property
    def step_number(self) -> int:
        return 10

    def execute(self, spec: IngestionSpec, cache: SampleCache) -> StepResult:
        logger.info(
            "Step 10: Publication settings: datasource=%s, append=%s",
            spec.datasource,
            spec.append_to_existing,
        )

        return StepResult(
            step_name=self.name,
            metadata={
                "datasource": spec.datasource,
                "append_to_existing": spec.append_to_existing,
            },
        )

    def validate(self, spec: IngestionSpec) -> list[str]:
        errors: list[str] = []
        if not spec.datasource:
            errors.append("Datasource name is required")
        if " " in spec.datasource:
            errors.append("Datasource name should not contain spaces")
        return errors
