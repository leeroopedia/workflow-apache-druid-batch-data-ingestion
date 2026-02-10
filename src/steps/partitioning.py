"""Step 8: Partitioning Configuration – set segment granularity and secondary partitioning.

This is a configuration-only step (no sampler API call). It sets the
segment granularity and secondary partitioning strategy on the spec.
"""

from __future__ import annotations

import logging

from src.models.ingestion_spec import IngestionSpec
from src.steps.base import PipelineStep, StepResult
from src.utils.cache import SampleCache

logger = logging.getLogger(__name__)

VALID_GRANULARITIES = {
    "SECOND", "MINUTE", "FIVE_MINUTE", "TEN_MINUTE", "FIFTEEN_MINUTE",
    "THIRTY_MINUTE", "HOUR", "SIX_HOUR", "DAY", "WEEK", "MONTH",
    "QUARTER", "YEAR", "ALL",
}

VALID_PARTITION_TYPES = {"dynamic", "hashed", "range", "single_dim"}


class PartitioningStep(PipelineStep):
    """Configure segment granularity and secondary partitioning strategy."""

    @property
    def name(self) -> str:
        return "Partitioning Configuration"

    @property
    def step_number(self) -> int:
        return 8

    def execute(self, spec: IngestionSpec, cache: SampleCache) -> StepResult:
        logger.info(
            "Step 8: Configuring partitioning: segment_granularity=%s, type=%s",
            spec.segment_granularity,
            spec.partitions_spec.get("type", "dynamic"),
        )

        return StepResult(
            step_name=self.name,
            metadata={
                "segment_granularity": spec.segment_granularity,
                "partition_type": spec.partitions_spec.get("type", "dynamic"),
            },
        )

    def validate(self, spec: IngestionSpec) -> list[str]:
        errors: list[str] = []
        gran = spec.segment_granularity.upper()
        if gran not in VALID_GRANULARITIES:
            errors.append(
                f"Invalid segment granularity '{gran}'. "
                f"Valid values: {', '.join(sorted(VALID_GRANULARITIES))}"
            )
        part_type = spec.partitions_spec.get("type", "dynamic")
        if part_type not in VALID_PARTITION_TYPES:
            errors.append(
                f"Invalid partition type '{part_type}'. "
                f"Valid values: {', '.join(sorted(VALID_PARTITION_TYPES))}"
            )
        return errors
