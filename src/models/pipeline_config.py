"""Pipeline configuration model for controlling the batch ingestion workflow.

Allows declarative configuration via YAML or dict, covering all 11 steps
of the ingestion pipeline.
"""

from __future__ import annotations

import logging
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Optional

import yaml

logger = logging.getLogger(__name__)


@dataclass
class SourceConfig:
    """Configuration for the data source connection (Steps 1-2).

    Attributes:
        type: Input source type (e.g., "http", "local", "s3", "google", "azure", "hdfs", "inline", "druid").
        uris: List of URIs for http/s3/google/azure sources.
        base_dir: Base directory for local file sources.
        filter: File filter pattern for local sources (e.g., "*.json").
        prefixes: S3/GCS/Azure prefixes for listing objects.
        properties: Additional source-specific properties (credentials, etc.).
    """

    type: str = "http"
    uris: list[str] = field(default_factory=list)
    base_dir: Optional[str] = None
    filter: Optional[str] = None
    prefixes: list[str] = field(default_factory=list)
    properties: dict[str, Any] = field(default_factory=dict)

    def to_input_source(self) -> dict[str, Any]:
        """Convert to a Druid inputSource spec fragment."""
        source: dict[str, Any] = {"type": self.type}
        if self.uris:
            source["uris"] = self.uris
        if self.base_dir:
            source["baseDir"] = self.base_dir
        if self.filter:
            source["filter"] = self.filter
        if self.prefixes:
            source["prefixes"] = self.prefixes
        source.update(self.properties)
        return source


@dataclass
class FormatConfig:
    """Configuration for data format parsing (Step 3).

    Attributes:
        type: Input format type (e.g., "json", "csv", "tsv", "parquet", "orc", "avro_ocf", "regex").
        find_columns_from_header: Whether to use the first row as column headers (CSV/TSV).
        skip_header_rows: Number of header rows to skip.
        columns: Explicit column names (if not derived from header).
        delimiter: Field delimiter for delimited formats.
        list_delimiter: Multi-value list delimiter.
        pattern: Regex pattern for regex format type.
    """

    type: str = "json"
    find_columns_from_header: Optional[bool] = None
    skip_header_rows: int = 0
    columns: list[str] = field(default_factory=list)
    delimiter: Optional[str] = None
    list_delimiter: Optional[str] = None
    pattern: Optional[str] = None

    def to_input_format(self) -> dict[str, Any]:
        """Convert to a Druid inputFormat spec fragment."""
        fmt: dict[str, Any] = {"type": self.type}
        if self.find_columns_from_header is not None:
            fmt["findColumnsFromHeader"] = self.find_columns_from_header
        if self.skip_header_rows:
            fmt["skipHeaderRows"] = self.skip_header_rows
        if self.columns:
            fmt["columns"] = self.columns
        if self.delimiter:
            fmt["delimiter"] = self.delimiter
        if self.list_delimiter:
            fmt["listDelimiter"] = self.list_delimiter
        if self.pattern:
            fmt["pattern"] = self.pattern
        return fmt


@dataclass
class TimestampConfig:
    """Configuration for timestamp extraction (Step 4).

    Attributes:
        column: Name of the column to use as the primary timestamp.
        format: Timestamp format pattern (ISO 8601, Joda, or "auto").
        missing_value: Fallback timestamp when the column is null.
    """

    column: str = "__time"
    format: str = "auto"
    missing_value: Optional[str] = None

    def to_timestamp_spec(self) -> dict[str, Any]:
        spec: dict[str, Any] = {"column": self.column, "format": self.format}
        if self.missing_value:
            spec["missingValue"] = self.missing_value
        return spec


@dataclass
class TransformEntry:
    """A single column transformation (Step 5).

    Attributes:
        name: Output column name for the transformation result.
        expression: Druid expression to evaluate (e.g., "concat(city, ', ', state)").
    """

    name: str = ""
    expression: str = ""

    def to_dict(self) -> dict[str, str]:
        return {"type": "expression", "name": self.name, "expression": self.expression}


@dataclass
class FilterConfig:
    """Configuration for row-level data filtering (Step 6).

    Attributes:
        type: Filter type ("selector", "regex", "range", "and", "or", "not").
        dimension: Column name to filter on.
        value: Value for selector filters.
        pattern: Regex pattern for regex filters.
        children: Nested filter configs for boolean combinators.
    """

    type: str = "selector"
    dimension: Optional[str] = None
    value: Optional[str] = None
    pattern: Optional[str] = None
    children: list[FilterConfig] = field(default_factory=list)

    def to_filter_spec(self) -> dict[str, Any]:
        spec: dict[str, Any] = {"type": self.type}
        if self.dimension:
            spec["dimension"] = self.dimension
        if self.value is not None:
            spec["value"] = self.value
        if self.pattern:
            spec["pattern"] = self.pattern
        if self.children:
            spec["fields"] = [c.to_filter_spec() for c in self.children]
        return spec


@dataclass
class SchemaConfig:
    """Configuration for schema definition (Step 7).

    Attributes:
        dimensions: List of dimension specs (string name or {"name": ..., "type": ...}).
        metrics: List of metric aggregator specs.
        dimension_exclusions: Columns to exclude from auto-detection.
        rollup: Whether to enable rollup (pre-aggregation).
        query_granularity: Granularity for rollup (e.g., "none", "minute", "hour").
    """

    dimensions: list[Any] = field(default_factory=list)
    metrics: list[dict[str, Any]] = field(default_factory=list)
    dimension_exclusions: list[str] = field(default_factory=list)
    rollup: bool = False
    query_granularity: str = "none"


@dataclass
class PartitioningConfig:
    """Configuration for segment partitioning (Step 8).

    Attributes:
        segment_granularity: Time granularity for segments (e.g., "DAY", "HOUR", "MONTH").
        type: Secondary partitioning strategy ("dynamic", "hashed", "range", "single_dim").
        target_rows_per_segment: Target number of rows per segment.
        max_rows_per_segment: Maximum rows per segment.
        partition_dimensions: Columns for hashed/range partitioning.
    """

    segment_granularity: str = "DAY"
    type: str = "dynamic"
    target_rows_per_segment: Optional[int] = None
    max_rows_per_segment: Optional[int] = None
    partition_dimensions: list[str] = field(default_factory=list)

    def to_partitions_spec(self) -> dict[str, Any]:
        spec: dict[str, Any] = {"type": self.type}
        if self.target_rows_per_segment is not None:
            spec["targetRowsPerSegment"] = self.target_rows_per_segment
        if self.max_rows_per_segment is not None:
            spec["maxRowsPerSegment"] = self.max_rows_per_segment
        if self.partition_dimensions:
            spec["partitionDimensions"] = self.partition_dimensions
        return spec


@dataclass
class TuningConfig:
    """Configuration for ingestion performance tuning (Step 9).

    Attributes:
        max_rows_in_memory: Maximum rows buffered in memory before persisting.
        max_bytes_in_memory: Maximum bytes in memory before persisting.
        max_total_rows: Maximum total rows across all persisted files before push.
        max_num_concurrent_sub_tasks: Parallel sub-task count for index_parallel.
        max_retry: Number of task retries on failure.
    """

    max_rows_in_memory: Optional[int] = None
    max_bytes_in_memory: Optional[int] = None
    max_total_rows: Optional[int] = None
    max_num_concurrent_sub_tasks: Optional[int] = None
    max_retry: Optional[int] = None

    def to_tuning_fields(self) -> dict[str, Any]:
        """Return only non-None fields for merging into tuningConfig."""
        fields: dict[str, Any] = {}
        if self.max_rows_in_memory is not None:
            fields["maxRowsInMemory"] = self.max_rows_in_memory
        if self.max_bytes_in_memory is not None:
            fields["maxBytesInMemory"] = self.max_bytes_in_memory
        if self.max_total_rows is not None:
            fields["maxTotalRows"] = self.max_total_rows
        if self.max_num_concurrent_sub_tasks is not None:
            fields["maxNumConcurrentSubTasks"] = self.max_num_concurrent_sub_tasks
        if self.max_retry is not None:
            fields["maxRetry"] = self.max_retry
        return fields


@dataclass
class PublicationConfig:
    """Configuration for publication settings (Step 10).

    Attributes:
        datasource: Target datasource name in Druid.
        append: If True, append to existing datasource; if False, overwrite.
    """

    datasource: str = ""
    append: bool = False


@dataclass
class PipelineConfig:
    """Top-level configuration encompassing all 11 pipeline steps.

    Attributes:
        druid_url: Base URL of the Druid Router or Coordinator (e.g., "http://localhost:8888").
        source: Data source connection config.
        format: Data format parsing config.
        timestamp: Timestamp extraction config.
        transforms: List of column transformations.
        filter: Optional row-level filter config.
        schema: Schema definition config.
        partitioning: Segment partitioning config.
        tuning: Performance tuning config.
        publication: Publication settings config.
        request_timeout: HTTP request timeout in seconds.
        sample_num_rows: Number of rows requested from sampler API.
    """

    druid_url: str = "http://localhost:8888"
    source: SourceConfig = field(default_factory=SourceConfig)
    format: FormatConfig = field(default_factory=FormatConfig)
    timestamp: TimestampConfig = field(default_factory=TimestampConfig)
    transforms: list[TransformEntry] = field(default_factory=list)
    filter: Optional[FilterConfig] = None
    schema: SchemaConfig = field(default_factory=SchemaConfig)
    partitioning: PartitioningConfig = field(default_factory=PartitioningConfig)
    tuning: TuningConfig = field(default_factory=TuningConfig)
    publication: PublicationConfig = field(default_factory=PublicationConfig)
    request_timeout: int = 30
    sample_num_rows: int = 500

    @classmethod
    def from_yaml(cls, path: str | Path) -> PipelineConfig:
        """Load pipeline config from a YAML file."""
        with open(path) as f:
            data = yaml.safe_load(f)
        return cls.from_dict(data)

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> PipelineConfig:
        """Construct a PipelineConfig from a nested dictionary."""
        config = cls()
        config.druid_url = data.get("druid_url", config.druid_url)
        config.request_timeout = data.get("request_timeout", config.request_timeout)
        config.sample_num_rows = data.get("sample_num_rows", config.sample_num_rows)

        if "source" in data:
            s = data["source"]
            config.source = SourceConfig(
                type=s.get("type", "http"),
                uris=s.get("uris", []),
                base_dir=s.get("base_dir"),
                filter=s.get("filter"),
                prefixes=s.get("prefixes", []),
                properties=s.get("properties", {}),
            )

        if "format" in data:
            f = data["format"]
            config.format = FormatConfig(
                type=f.get("type", "json"),
                find_columns_from_header=f.get("find_columns_from_header"),
                skip_header_rows=f.get("skip_header_rows", 0),
                columns=f.get("columns", []),
                delimiter=f.get("delimiter"),
                list_delimiter=f.get("list_delimiter"),
                pattern=f.get("pattern"),
            )

        if "timestamp" in data:
            t = data["timestamp"]
            config.timestamp = TimestampConfig(
                column=t.get("column", "__time"),
                format=t.get("format", "auto"),
                missing_value=t.get("missing_value"),
            )

        if "transforms" in data:
            config.transforms = [
                TransformEntry(name=t["name"], expression=t["expression"])
                for t in data["transforms"]
            ]

        if "filter" in data and data["filter"]:
            config.filter = cls._parse_filter(data["filter"])

        if "schema" in data:
            sc = data["schema"]
            config.schema = SchemaConfig(
                dimensions=sc.get("dimensions", []),
                metrics=sc.get("metrics", []),
                dimension_exclusions=sc.get("dimension_exclusions", []),
                rollup=sc.get("rollup", False),
                query_granularity=sc.get("query_granularity", "none"),
            )

        if "partitioning" in data:
            p = data["partitioning"]
            config.partitioning = PartitioningConfig(
                segment_granularity=p.get("segment_granularity", "DAY"),
                type=p.get("type", "dynamic"),
                target_rows_per_segment=p.get("target_rows_per_segment"),
                max_rows_per_segment=p.get("max_rows_per_segment"),
                partition_dimensions=p.get("partition_dimensions", []),
            )

        if "tuning" in data:
            tu = data["tuning"]
            config.tuning = TuningConfig(
                max_rows_in_memory=tu.get("max_rows_in_memory"),
                max_bytes_in_memory=tu.get("max_bytes_in_memory"),
                max_total_rows=tu.get("max_total_rows"),
                max_num_concurrent_sub_tasks=tu.get("max_num_concurrent_sub_tasks"),
                max_retry=tu.get("max_retry"),
            )

        if "publication" in data:
            pub = data["publication"]
            config.publication = PublicationConfig(
                datasource=pub.get("datasource", ""),
                append=pub.get("append", False),
            )

        return config

    @staticmethod
    def _parse_filter(data: dict[str, Any]) -> FilterConfig:
        children = []
        if "children" in data:
            children = [PipelineConfig._parse_filter(c) for c in data["children"]]
        return FilterConfig(
            type=data.get("type", "selector"),
            dimension=data.get("dimension"),
            value=data.get("value"),
            pattern=data.get("pattern"),
            children=children,
        )
