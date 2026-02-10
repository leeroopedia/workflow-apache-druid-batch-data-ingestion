"""Base class for pipeline steps.

Defines the common interface that all 11 ingestion steps implement.
"""

from __future__ import annotations

import logging
from abc import ABC, abstractmethod
from typing import Any

from src.client.sampler_client import SamplerClient
from src.models.ingestion_spec import IngestionSpec
from src.models.sample_response import SampleResponse
from src.utils.cache import SampleCache

logger = logging.getLogger(__name__)


class StepResult:
    """Result of executing a pipeline step.

    Attributes:
        step_name: Name of the step that produced this result.
        sample_response: Optional sample response from the Druid sampler.
        metadata: Additional step-specific metadata.
    """

    def __init__(
        self,
        step_name: str,
        sample_response: SampleResponse | None = None,
        metadata: dict[str, Any] | None = None,
    ) -> None:
        self.step_name = step_name
        self.sample_response = sample_response
        self.metadata = metadata or {}


class PipelineStep(ABC):
    """Abstract base class for ingestion pipeline steps.

    Each step receives the current ingestion spec and sample cache,
    performs its configuration and optional sampling, and returns a result.
    """

    def __init__(self, sampler: SamplerClient | None = None) -> None:
        self._sampler = sampler

    @property
    @abstractmethod
    def name(self) -> str:
        """Human-readable name of this step."""

    @property
    @abstractmethod
    def step_number(self) -> int:
        """Step number in the 11-step pipeline (1-11)."""

    @abstractmethod
    def execute(
        self,
        spec: IngestionSpec,
        cache: SampleCache,
    ) -> StepResult:
        """Execute this pipeline step.

        Args:
            spec: The current ingestion spec (modified in place).
            cache: Sample cache for row reuse across steps.

        Returns:
            StepResult with optional sample response and metadata.
        """

    def validate(self, spec: IngestionSpec) -> list[str]:
        """Validate the spec state after this step.

        Override in subclasses to add step-specific validation.

        Args:
            spec: The ingestion spec to validate.

        Returns:
            List of validation error messages (empty if valid).
        """
        return []
