"""Utilities for building and manipulating Druid ingestion specs.

Provides helper methods for constructing spec fragments from pipeline
configuration and merging sampler results into the evolving spec.
"""

from __future__ import annotations

import logging
from typing import Any, Optional

from src.models.ingestion_spec import IngestionSpec
from src.models.pipeline_config import PipelineConfig
from src.models.sample_response import SampleResponse

logger = logging.getLogger(__name__)


class SpecBuilder:
    """Builds an IngestionSpec progressively from pipeline config and sample responses.

    Each method applies one step's configuration to the spec, returning
    the builder for fluent chaining.
    """

    def __init__(self, config: PipelineConfig) -> None:
        self._config = config
        self._spec = IngestionSpec()

    @property
    def spec(self) -> IngestionSpec:
        """Return the current ingestion spec."""
        return self._spec

    def apply_source(self) -> SpecBuilder:
        """Apply input source configuration (Steps 1-2)."""
        self._spec.input_source = self._config.source.to_input_source()
        logger.info(
            "Applied input source: type=%s",
            self._config.source.type,
        )
        return self

    def apply_format(self, detected_format: Optional[dict[str, Any]] = None) -> SpecBuilder:
        """Apply input format configuration (Step 3).

        Args:
            detected_format: Format auto-detected by the sampler. If provided,
                merges with user config (user config takes precedence).
        """
        if detected_format and self._config.format.type == "json":
            # Use detected format as base, override with explicit config
            fmt = {**detected_format, **self._config.format.to_input_format()}
        else:
            fmt = self._config.format.to_input_format()
        self._spec.input_format = fmt
        logger.info("Applied input format: type=%s", fmt.get("type"))
        return self

    def apply_timestamp(self) -> SpecBuilder:
        """Apply timestamp configuration (Step 4)."""
        self._spec.timestamp_spec = self._config.timestamp.to_timestamp_spec()
        logger.info(
            "Applied timestamp spec: column=%s, format=%s",
            self._config.timestamp.column,
            self._config.timestamp.format,
        )
        return self

    def apply_transforms(self) -> SpecBuilder:
        """Apply data transformations (Step 5)."""
        transforms = [t.to_dict() for t in self._config.transforms]
        self._spec.transforms = transforms
        logger.info("Applied %d transforms", len(transforms))
        return self

    def apply_filter(self) -> SpecBuilder:
        """Apply data filter (Step 6)."""
        if self._config.filter:
            self._spec.filter = self._config.filter.to_filter_spec()
            logger.info("Applied filter: type=%s", self._config.filter.type)
        else:
            logger.info("No filter configured, skipping")
        return self

    def apply_schema(
        self,
        auto_dimensions: Optional[list[dict[str, Any]]] = None,
    ) -> SpecBuilder:
        """Apply schema configuration (Step 7).

        Args:
            auto_dimensions: Dimensions auto-detected from sample response.
                Used when no explicit dimensions are configured.
        """
        schema = self._config.schema

        if schema.dimensions:
            self._spec.dimensions = schema.dimensions
        elif auto_dimensions:
            self._spec.dimensions = auto_dimensions
            logger.info("Using %d auto-detected dimensions", len(auto_dimensions))

        if schema.dimension_exclusions:
            self._spec.dimensions_spec["dimensionExclusions"] = schema.dimension_exclusions

        if schema.metrics:
            self._spec.metrics_spec = schema.metrics

        self._spec.rollup = schema.rollup
        self._spec.query_granularity = schema.query_granularity
        logger.info(
            "Applied schema: %d dimensions, %d metrics, rollup=%s",
            len(self._spec.dimensions),
            len(self._spec.metrics_spec),
            schema.rollup,
        )
        return self

    def apply_partitioning(self) -> SpecBuilder:
        """Apply partitioning configuration (Step 8)."""
        self._spec.segment_granularity = self._config.partitioning.segment_granularity
        self._spec.partitions_spec = self._config.partitioning.to_partitions_spec()
        logger.info(
            "Applied partitioning: segment_granularity=%s, type=%s",
            self._config.partitioning.segment_granularity,
            self._config.partitioning.type,
        )
        return self

    def apply_tuning(self) -> SpecBuilder:
        """Apply tuning parameters (Step 9)."""
        tuning_fields = self._config.tuning.to_tuning_fields()
        self._spec.tuning_config.update(tuning_fields)
        logger.info("Applied %d tuning parameters", len(tuning_fields))
        return self

    def apply_publication(self) -> SpecBuilder:
        """Apply publication settings (Step 10)."""
        if self._config.publication.datasource:
            self._spec.datasource = self._config.publication.datasource
        self._spec.append_to_existing = self._config.publication.append
        logger.info(
            "Applied publication: datasource=%s, append=%s",
            self._spec.datasource,
            self._spec.append_to_existing,
        )
        return self

    def build(self) -> IngestionSpec:
        """Apply all steps and return the final spec."""
        self.apply_source()
        self.apply_format()
        self.apply_timestamp()
        self.apply_transforms()
        self.apply_filter()
        self.apply_schema()
        self.apply_partitioning()
        self.apply_tuning()
        self.apply_publication()
        return self._spec


def guess_dimensions_from_sample(
    sample: SampleResponse,
    exclude_time: bool = True,
) -> list[dict[str, Any]]:
    """Auto-detect dimensions from a sample response.

    Examines the logical segment schema to build dimension specs,
    mapping Druid column types to dimension types.

    Args:
        sample: SampleResponse from any sampling phase.
        exclude_time: Whether to exclude the __time column.

    Returns:
        List of dimension specs suitable for dimensionsSpec.dimensions.
    """
    type_map = {
        "STRING": "string",
        "LONG": "long",
        "FLOAT": "float",
        "DOUBLE": "double",
        "COMPLEX<json>": "json",
    }
    dimensions: list[dict[str, Any]] = []
    for col in sample.logical_segment_schema:
        name = col.get("name", "")
        col_type = col.get("type", "STRING").upper()
        if exclude_time and name == "__time":
            continue
        druid_type = type_map.get(col_type, "string")
        if druid_type == "string":
            dimensions.append(name)
        else:
            dimensions.append({"name": name, "type": druid_type})
    return dimensions
