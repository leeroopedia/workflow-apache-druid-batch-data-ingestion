"""Step 11: Spec Review and Submission – submit the ingestion task to Druid.

Posts the complete ingestion spec to the Druid Overlord task API
(POST /druid/indexer/v1/task) and returns the assigned task ID.
"""

from __future__ import annotations

import logging
from typing import Any

from src.client.druid_client import DruidClient
from src.models.ingestion_spec import IngestionSpec
from src.steps.base import PipelineStep, StepResult
from src.utils.cache import SampleCache

logger = logging.getLogger(__name__)

TASK_SUBMISSION_ENDPOINT = "/druid/indexer/v1/task"


class SubmissionStep(PipelineStep):
    """Submit the complete ingestion spec as a batch task to Druid.

    Unlike other steps, this step uses the DruidClient directly
    (not the SamplerClient) to POST the spec to the task endpoint.
    """

    def __init__(self, druid_client: DruidClient | None = None, **kwargs: Any) -> None:
        super().__init__(**kwargs)
        self._druid_client = druid_client

    @property
    def name(self) -> str:
        return "Spec Review and Submission"

    @property
    def step_number(self) -> int:
        return 11

    def execute(self, spec: IngestionSpec, cache: SampleCache) -> StepResult:
        logger.info("Step 11: Reviewing and submitting ingestion spec")
        logger.info("Spec summary: %s", repr(spec))

        # Validate before submission
        errors = self.validate(spec)
        if errors:
            error_msg = "; ".join(errors)
            logger.error("Spec validation failed: %s", error_msg)
            return StepResult(
                step_name=self.name,
                metadata={"submitted": False, "errors": errors},
            )

        if self._druid_client is None:
            logger.warning("No Druid client available, performing dry-run only")
            return StepResult(
                step_name=self.name,
                metadata={
                    "submitted": False,
                    "dry_run": True,
                    "spec_json": spec.to_json(),
                },
            )

        # Submit the task
        logger.info("Submitting task to %s", TASK_SUBMISSION_ENDPOINT)
        response = self._druid_client.post(TASK_SUBMISSION_ENDPOINT, spec.to_dict())
        task_id = response.get("task", "unknown")
        logger.info("Task submitted successfully: task_id=%s", task_id)

        return StepResult(
            step_name=self.name,
            metadata={
                "submitted": True,
                "task_id": task_id,
            },
        )

    def validate(self, spec: IngestionSpec) -> list[str]:
        errors: list[str] = []
        if not spec.datasource:
            errors.append("Datasource name is required before submission")
        if not spec.input_source.get("type"):
            errors.append("Input source must be configured before submission")
        if not spec.timestamp_spec.get("column"):
            errors.append("Timestamp spec must be configured before submission")
        return errors
