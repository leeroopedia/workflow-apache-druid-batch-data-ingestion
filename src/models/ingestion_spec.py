"""Ingestion spec model representing a complete Druid batch ingestion specification.

The ingestion spec is the central data structure that flows through all 11 steps
of the batch ingestion pipeline. Each step modifies a portion of the spec.

Reference: https://druid.apache.org/docs/latest/ingestion/ingestion-spec.html
"""

from __future__ import annotations

import copy
import json
import logging
from pathlib import Path
from typing import Any, Optional

logger = logging.getLogger(__name__)


class IngestionSpec:
    """Mutable wrapper around a Druid native batch ingestion spec.

    The spec follows the structure:
        {
            "type": "index_parallel",
            "spec": {
                "ioConfig": { "type": "index_parallel", "inputSource": {...}, "inputFormat": {...} },
                "dataSchema": {
                    "dataSource": "...",
                    "timestampSpec": {...},
                    "transformSpec": { "transforms": [...], "filter": {...} },
                    "dimensionsSpec": { "dimensions": [...] },
                    "metricsSpec": [...],
                    "granularitySpec": { "segmentGranularity": "...", "queryGranularity": "...", "rollup": bool }
                },
                "tuningConfig": { "type": "index_parallel", ... }
            }
        }
    """

    def __init__(self, raw: Optional[dict[str, Any]] = None) -> None:
        if raw is not None:
            self._raw = copy.deepcopy(raw)
        else:
            self._raw = self._default_spec()

    # ------------------------------------------------------------------
    # Factory helpers
    # ------------------------------------------------------------------

    @classmethod
    def from_file(cls, path: str | Path) -> IngestionSpec:
        """Load an ingestion spec from a JSON file."""
        with open(path) as f:
            data = json.load(f)
        logger.info("Loaded ingestion spec from %s", path)
        return cls(data)

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> IngestionSpec:
        """Create an ingestion spec from a dictionary."""
        return cls(data)

    # ------------------------------------------------------------------
    # Serialization
    # ------------------------------------------------------------------

    def to_dict(self) -> dict[str, Any]:
        """Return a deep copy of the raw spec dictionary."""
        return copy.deepcopy(self._raw)

    def to_json(self, indent: int = 2) -> str:
        """Serialize the spec to a JSON string."""
        return json.dumps(self._raw, indent=indent)

    def save(self, path: str | Path) -> None:
        """Write the spec to a JSON file."""
        with open(path, "w") as f:
            json.dump(self._raw, f, indent=2)
        logger.info("Saved ingestion spec to %s", path)

    # ------------------------------------------------------------------
    # Accessors – top level
    # ------------------------------------------------------------------

    @property
    def spec(self) -> dict[str, Any]:
        return self._raw.setdefault("spec", {})

    @property
    def task_type(self) -> str:
        return self._raw.get("type", "index_parallel")

    # ------------------------------------------------------------------
    # ioConfig
    # ------------------------------------------------------------------

    @property
    def io_config(self) -> dict[str, Any]:
        return self.spec.setdefault("ioConfig", {"type": "index_parallel"})

    @property
    def input_source(self) -> dict[str, Any]:
        return self.io_config.setdefault("inputSource", {})

    @input_source.setter
    def input_source(self, value: dict[str, Any]) -> None:
        self.io_config["inputSource"] = value

    @property
    def input_format(self) -> dict[str, Any]:
        return self.io_config.setdefault("inputFormat", {})

    @input_format.setter
    def input_format(self, value: dict[str, Any]) -> None:
        self.io_config["inputFormat"] = value

    @property
    def append_to_existing(self) -> bool:
        return self.io_config.get("appendToExisting", False)

    @append_to_existing.setter
    def append_to_existing(self, value: bool) -> None:
        self.io_config["appendToExisting"] = value

    # ------------------------------------------------------------------
    # dataSchema
    # ------------------------------------------------------------------

    @property
    def data_schema(self) -> dict[str, Any]:
        return self.spec.setdefault("dataSchema", {})

    @property
    def datasource(self) -> str:
        return self.data_schema.get("dataSource", "")

    @datasource.setter
    def datasource(self, value: str) -> None:
        self.data_schema["dataSource"] = value

    @property
    def timestamp_spec(self) -> dict[str, Any]:
        return self.data_schema.setdefault("timestampSpec", {})

    @timestamp_spec.setter
    def timestamp_spec(self, value: dict[str, Any]) -> None:
        self.data_schema["timestampSpec"] = value

    @property
    def transform_spec(self) -> dict[str, Any]:
        return self.data_schema.setdefault("transformSpec", {})

    @property
    def transforms(self) -> list[dict[str, Any]]:
        return self.transform_spec.setdefault("transforms", [])

    @transforms.setter
    def transforms(self, value: list[dict[str, Any]]) -> None:
        self.transform_spec["transforms"] = value

    @property
    def filter(self) -> Optional[dict[str, Any]]:
        return self.transform_spec.get("filter")

    @filter.setter
    def filter(self, value: Optional[dict[str, Any]]) -> None:
        if value is None:
            self.transform_spec.pop("filter", None)
        else:
            self.transform_spec["filter"] = value

    @property
    def dimensions_spec(self) -> dict[str, Any]:
        return self.data_schema.setdefault("dimensionsSpec", {})

    @property
    def dimensions(self) -> list[Any]:
        return self.dimensions_spec.setdefault("dimensions", [])

    @dimensions.setter
    def dimensions(self, value: list[Any]) -> None:
        self.dimensions_spec["dimensions"] = value

    @property
    def metrics_spec(self) -> list[dict[str, Any]]:
        return self.data_schema.setdefault("metricsSpec", [])

    @metrics_spec.setter
    def metrics_spec(self, value: list[dict[str, Any]]) -> None:
        self.data_schema["metricsSpec"] = value

    @property
    def granularity_spec(self) -> dict[str, Any]:
        return self.data_schema.setdefault("granularitySpec", {})

    @property
    def segment_granularity(self) -> str:
        return self.granularity_spec.get("segmentGranularity", "DAY")

    @segment_granularity.setter
    def segment_granularity(self, value: str) -> None:
        self.granularity_spec["segmentGranularity"] = value

    @property
    def query_granularity(self) -> str:
        return self.granularity_spec.get("queryGranularity", "none")

    @query_granularity.setter
    def query_granularity(self, value: str) -> None:
        self.granularity_spec["queryGranularity"] = value

    @property
    def rollup(self) -> bool:
        return self.granularity_spec.get("rollup", False)

    @rollup.setter
    def rollup(self, value: bool) -> None:
        self.granularity_spec["rollup"] = value

    # ------------------------------------------------------------------
    # tuningConfig
    # ------------------------------------------------------------------

    @property
    def tuning_config(self) -> dict[str, Any]:
        return self.spec.setdefault("tuningConfig", {"type": "index_parallel"})

    @property
    def partitions_spec(self) -> dict[str, Any]:
        return self.tuning_config.setdefault("partitionsSpec", {"type": "dynamic"})

    @partitions_spec.setter
    def partitions_spec(self, value: dict[str, Any]) -> None:
        self.tuning_config["partitionsSpec"] = value

    # ------------------------------------------------------------------
    # Internals
    # ------------------------------------------------------------------

    @staticmethod
    def _default_spec() -> dict[str, Any]:
        return {
            "type": "index_parallel",
            "spec": {
                "ioConfig": {"type": "index_parallel"},
                "dataSchema": {
                    "granularitySpec": {
                        "segmentGranularity": "DAY",
                        "queryGranularity": "none",
                        "rollup": False,
                    }
                },
                "tuningConfig": {"type": "index_parallel"},
            },
        }

    def __repr__(self) -> str:
        ds = self.datasource or "<unset>"
        src_type = self.input_source.get("type", "<unset>")
        return f"IngestionSpec(datasource={ds!r}, source_type={src_type!r})"
