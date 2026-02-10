"""Main pipeline orchestrator for the batch data ingestion workflow.

Coordinates the 11-step ingestion pipeline, executing each step in sequence
and collecting results. Supports both live mode (with Druid API calls) and
dry-run mode (spec generation only).
"""

from __future__ import annotations

import logging
from dataclasses import dataclass, field
from typing import Any, Optional

from src.client.druid_client import DruidClient
from src.client.sampler_client import SamplerClient
from src.models.ingestion_spec import IngestionSpec
from src.models.pipeline_config import PipelineConfig
from src.steps.base import PipelineStep, StepResult
from src.steps.data_filter import DataFilterStep
from src.steps.data_parsing import DataParsingStep
from src.steps.data_transform import DataTransformStep
from src.steps.partitioning import PartitioningStep
from src.steps.publication import PublicationStep
from src.steps.schema_definition import SchemaDefinitionStep
from src.steps.source_connection import SourceConnectionStep
from src.steps.submission import SubmissionStep
from src.steps.timestamp_config import TimestampConfigStep
from src.steps.tuning import TuningStep
from src.utils.cache import SampleCache
from src.utils.spec_builder import SpecBuilder, guess_dimensions_from_sample

logger = logging.getLogger(__name__)


@dataclass
class PipelineResult:
    """Aggregated result of the full pipeline execution.

    Attributes:
        spec: The final ingestion spec.
        step_results: Results from each executed step.
        task_id: Task ID if the spec was submitted to Druid.
        dry_run: True if the pipeline ran without submitting to Druid.
        errors: List of validation errors from all steps.
    """

    spec: IngestionSpec = field(default_factory=IngestionSpec)
    step_results: list[StepResult] = field(default_factory=list)
    task_id: Optional[str] = None
    dry_run: bool = False
    errors: list[str] = field(default_factory=list)

    @property
    def success(self) -> bool:
        return len(self.errors) == 0 and (self.task_id is not None or self.dry_run)


class BatchIngestionPipeline:
    """Orchestrates the 11-step batch data ingestion workflow.

    The pipeline can run in two modes:
    1. **Live mode**: Connects to a Druid cluster, samples data at each step,
       and submits the final ingestion task.
    2. **Dry-run mode**: Builds the ingestion spec from config without making
       any API calls, outputting the final spec as JSON.

    Args:
        config: Pipeline configuration covering all 11 steps.
        dry_run: If True, skip all API calls and just build the spec.
    """

    def __init__(self, config: PipelineConfig, dry_run: bool = False) -> None:
        self._config = config
        self._dry_run = dry_run
        self._spec = IngestionSpec()
        self._cache = SampleCache()
        self._druid_client: DruidClient | None = None
        self._sampler: SamplerClient | None = None

        if not dry_run:
            self._druid_client = DruidClient(
                base_url=config.druid_url,
                timeout=config.request_timeout,
            )
            self._sampler = SamplerClient(
                self._druid_client,
                num_rows=config.sample_num_rows,
            )

    def run(self) -> PipelineResult:
        """Execute the full 11-step pipeline.

        Returns:
            PipelineResult with the final spec, step results, and submission status.
        """
        result = PipelineResult(dry_run=self._dry_run)
        builder = SpecBuilder(self._config)

        try:
            # Step 1: Source Type Selection (config-only)
            logger.info("=" * 60)
            logger.info("Step 1: Source Type Selection — type=%s", self._config.source.type)
            builder.apply_source()

            # Step 2: Source Connection
            logger.info("=" * 60)
            builder.apply_format()
            step = SourceConnectionStep(sampler=self._sampler)
            step_result = step.execute(builder.spec, self._cache)
            result.step_results.append(step_result)

            # Step 3: Data Parsing
            logger.info("=" * 60)
            step = DataParsingStep(sampler=self._sampler)
            step_result = step.execute(builder.spec, self._cache)
            result.step_results.append(step_result)

            # Step 4: Timestamp Configuration
            logger.info("=" * 60)
            builder.apply_timestamp()
            step = TimestampConfigStep(sampler=self._sampler)
            step_result = step.execute(builder.spec, self._cache)
            result.step_results.append(step_result)

            # Step 5: Data Transformation
            logger.info("=" * 60)
            builder.apply_transforms()
            step = DataTransformStep(sampler=self._sampler)
            step_result = step.execute(builder.spec, self._cache)
            result.step_results.append(step_result)

            # Step 6: Data Filtering
            logger.info("=" * 60)
            builder.apply_filter()
            step = DataFilterStep(sampler=self._sampler)
            step_result = step.execute(builder.spec, self._cache)
            result.step_results.append(step_result)

            # Step 7: Schema Definition (auto-detect if no dimensions configured)
            logger.info("=" * 60)
            auto_dims = None
            if not self._config.schema.dimensions and step_result.sample_response:
                auto_dims = guess_dimensions_from_sample(step_result.sample_response)
            builder.apply_schema(auto_dimensions=auto_dims)
            step = SchemaDefinitionStep(sampler=self._sampler)
            step_result = step.execute(builder.spec, self._cache)
            result.step_results.append(step_result)

            # Step 8: Partitioning Configuration
            logger.info("=" * 60)
            builder.apply_partitioning()
            step = PartitioningStep(sampler=self._sampler)
            step_result = step.execute(builder.spec, self._cache)
            result.step_results.append(step_result)

            # Step 9: Tuning Parameters
            logger.info("=" * 60)
            builder.apply_tuning()
            step = TuningStep(sampler=self._sampler)
            step_result = step.execute(builder.spec, self._cache)
            result.step_results.append(step_result)

            # Step 10: Publication Settings
            logger.info("=" * 60)
            builder.apply_publication()
            step = PublicationStep(sampler=self._sampler)
            step_result = step.execute(builder.spec, self._cache)
            result.step_results.append(step_result)

            # Step 11: Spec Review and Submission
            logger.info("=" * 60)
            step = SubmissionStep(druid_client=self._druid_client)
            step_result = step.execute(builder.spec, self._cache)
            result.step_results.append(step_result)

            if step_result.metadata.get("task_id"):
                result.task_id = step_result.metadata["task_id"]

            result.spec = builder.spec
            logger.info("=" * 60)
            logger.info("Pipeline completed successfully")

        except Exception as e:
            logger.error("Pipeline failed at step: %s", e)
            result.errors.append(str(e))
            result.spec = builder.spec

        finally:
            if self._druid_client:
                self._druid_client.close()

        return result
