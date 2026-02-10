"""Models for Druid sampler API responses.

The sampler API returns preview data at each step of the ingestion wizard,
allowing validation of configuration before submitting the final task.

Reference: https://druid.apache.org/docs/latest/api-reference/data-ingestion-api
"""

from __future__ import annotations

import logging
from dataclasses import dataclass, field
from typing import Any, Optional

logger = logging.getLogger(__name__)


@dataclass
class SampleEntry:
    """A single row from the sampler response.

    Attributes:
        input: Raw input data before parsing.
        parsed: Parsed data after applying the input format.
        unparseable: True if the row could not be parsed.
        error: Error message if parsing failed for this row.
    """

    input: dict[str, Any] = field(default_factory=dict)
    parsed: Optional[dict[str, Any]] = None
    unparseable: bool = False
    error: Optional[str] = None

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> SampleEntry:
        return cls(
            input=data.get("input", {}),
            parsed=data.get("parsed"),
            unparseable=data.get("unparseable", False),
            error=data.get("error"),
        )


@dataclass
class SampleResponse:
    """Response from the Druid sampler API (POST /druid/indexer/v1/sampler).

    Attributes:
        data: List of sampled rows with input and parsed representations.
        logical_segment_schema: Detected column names and types.
        logical_dimensions: Logical dimension specs from the schema.
        physical_dimensions: Physical dimension specs.
        num_rows_read: Number of rows the sampler read from the source.
        num_rows_indexed: Number of rows that passed filtering and were indexed.
    """

    data: list[SampleEntry] = field(default_factory=list)
    logical_segment_schema: list[dict[str, str]] = field(default_factory=list)
    logical_dimensions: list[dict[str, Any]] = field(default_factory=list)
    physical_dimensions: list[dict[str, Any]] = field(default_factory=list)
    num_rows_read: int = 0
    num_rows_indexed: int = 0

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> SampleResponse:
        entries = [SampleEntry.from_dict(e) for e in data.get("data", [])]
        return cls(
            data=entries,
            logical_segment_schema=data.get("logicalSegmentSchema", []),
            logical_dimensions=data.get("logicalDimensions", []),
            physical_dimensions=data.get("physicalDimensions", []),
            num_rows_read=data.get("numRowsRead", 0),
            num_rows_indexed=data.get("numRowsIndexed", 0),
        )

    @property
    def column_names(self) -> list[str]:
        """Extract column names from the logical segment schema."""
        return [col["name"] for col in self.logical_segment_schema]

    @property
    def column_types(self) -> dict[str, str]:
        """Map column names to their detected types."""
        return {col["name"]: col["type"] for col in self.logical_segment_schema}

    @property
    def parsed_rows(self) -> list[dict[str, Any]]:
        """Return only successfully parsed rows."""
        return [
            entry.parsed
            for entry in self.data
            if entry.parsed is not None and not entry.unparseable
        ]

    @property
    def error_count(self) -> int:
        """Count rows that failed to parse."""
        return sum(1 for entry in self.data if entry.unparseable or entry.error)

    def get_cache_rows(self, max_rows: int = 20) -> list[dict[str, Any]]:
        """Extract rows suitable for caching across pipeline steps.

        The Druid sampler supports re-using cached rows from a previous step
        by converting them to an inline JSON input source. This avoids
        re-reading the original data source for each subsequent step.

        Args:
            max_rows: Maximum number of rows to cache (default 20, matching Druid console).

        Returns:
            List of dictionaries combining input and parsed fields.
        """
        rows: list[dict[str, Any]] = []
        for entry in self.data:
            if entry.parsed is not None and not entry.unparseable:
                row = {**entry.input, **entry.parsed}
                rows.append(row)
            if len(rows) >= max_rows:
                break
        return rows

    def summary(self) -> str:
        """Return a human-readable summary of the sample response."""
        lines = [
            f"Rows read: {self.num_rows_read}",
            f"Rows indexed: {self.num_rows_indexed}",
            f"Columns: {', '.join(self.column_names) if self.column_names else '(none detected)'}",
            f"Parse errors: {self.error_count}",
        ]
        return "\n".join(lines)
