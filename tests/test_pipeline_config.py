"""Tests for the PipelineConfig model."""

import tempfile
from pathlib import Path

import pytest

from src.models.pipeline_config import (
    FilterConfig,
    FormatConfig,
    PartitioningConfig,
    PipelineConfig,
    PublicationConfig,
    SchemaConfig,
    SourceConfig,
    TimestampConfig,
    TransformEntry,
    TuningConfig,
)


class TestSourceConfig:
    def test_http_source(self):
        src = SourceConfig(type="http", uris=["http://example.com/data.json"])
        result = src.to_input_source()
        assert result["type"] == "http"
        assert result["uris"] == ["http://example.com/data.json"]

    def test_local_source(self):
        src = SourceConfig(type="local", base_dir="/data", filter="*.json")
        result = src.to_input_source()
        assert result["type"] == "local"
        assert result["baseDir"] == "/data"
        assert result["filter"] == "*.json"

    def test_s3_source_with_properties(self):
        src = SourceConfig(
            type="s3",
            prefixes=["s3://bucket/prefix/"],
            properties={"accessKeyId": "key"},
        )
        result = src.to_input_source()
        assert result["type"] == "s3"
        assert result["prefixes"] == ["s3://bucket/prefix/"]
        assert result["accessKeyId"] == "key"


class TestFormatConfig:
    def test_json_format(self):
        fmt = FormatConfig(type="json")
        result = fmt.to_input_format()
        assert result == {"type": "json"}

    def test_csv_format(self):
        fmt = FormatConfig(type="csv", find_columns_from_header=True, delimiter=",")
        result = fmt.to_input_format()
        assert result["type"] == "csv"
        assert result["findColumnsFromHeader"] is True
        assert result["delimiter"] == ","


class TestTimestampConfig:
    def test_default_timestamp(self):
        ts = TimestampConfig()
        result = ts.to_timestamp_spec()
        assert result["column"] == "__time"
        assert result["format"] == "auto"

    def test_custom_timestamp(self):
        ts = TimestampConfig(column="event_time", format="iso", missing_value="2000-01-01")
        result = ts.to_timestamp_spec()
        assert result["column"] == "event_time"
        assert result["missingValue"] == "2000-01-01"


class TestTransformEntry:
    def test_to_dict(self):
        t = TransformEntry(name="full_name", expression="concat(first, ' ', last)")
        result = t.to_dict()
        assert result["type"] == "expression"
        assert result["name"] == "full_name"
        assert result["expression"] == "concat(first, ' ', last)"


class TestFilterConfig:
    def test_selector_filter(self):
        f = FilterConfig(type="selector", dimension="country", value="US")
        result = f.to_filter_spec()
        assert result == {"type": "selector", "dimension": "country", "value": "US"}

    def test_nested_filter(self):
        f = FilterConfig(
            type="and",
            children=[
                FilterConfig(type="selector", dimension="x", value="1"),
                FilterConfig(type="selector", dimension="y", value="2"),
            ],
        )
        result = f.to_filter_spec()
        assert result["type"] == "and"
        assert len(result["fields"]) == 2


class TestPartitioningConfig:
    def test_dynamic_partitioning(self):
        p = PartitioningConfig(type="dynamic")
        result = p.to_partitions_spec()
        assert result == {"type": "dynamic"}

    def test_hashed_partitioning(self):
        p = PartitioningConfig(
            type="hashed",
            target_rows_per_segment=5000000,
            partition_dimensions=["country"],
        )
        result = p.to_partitions_spec()
        assert result["type"] == "hashed"
        assert result["targetRowsPerSegment"] == 5000000
        assert result["partitionDimensions"] == ["country"]


class TestPipelineConfig:
    def test_from_dict_minimal(self):
        config = PipelineConfig.from_dict({
            "druid_url": "http://druid:8888",
            "source": {"type": "http", "uris": ["http://example.com/data.json"]},
            "publication": {"datasource": "test_ds"},
        })
        assert config.druid_url == "http://druid:8888"
        assert config.source.type == "http"
        assert config.publication.datasource == "test_ds"

    def test_from_yaml(self, tmp_path):
        yaml_content = """
druid_url: "http://localhost:8888"
source:
  type: "http"
  uris:
    - "http://example.com/data.json"
format:
  type: "json"
timestamp:
  column: "__time"
  format: "auto"
publication:
  datasource: "test_ds"
  append: false
"""
        yaml_path = tmp_path / "test_config.yaml"
        yaml_path.write_text(yaml_content)
        config = PipelineConfig.from_yaml(yaml_path)
        assert config.source.type == "http"
        assert config.format.type == "json"
        assert config.timestamp.column == "__time"
        assert config.publication.datasource == "test_ds"

    def test_from_dict_with_transforms(self):
        config = PipelineConfig.from_dict({
            "transforms": [
                {"name": "full_name", "expression": "concat(first, last)"},
            ],
        })
        assert len(config.transforms) == 1
        assert config.transforms[0].name == "full_name"

    def test_from_dict_with_filter(self):
        config = PipelineConfig.from_dict({
            "filter": {
                "type": "and",
                "children": [
                    {"type": "selector", "dimension": "x", "value": "1"},
                ],
            },
        })
        assert config.filter is not None
        assert config.filter.type == "and"
        assert len(config.filter.children) == 1
