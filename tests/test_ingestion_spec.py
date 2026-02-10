"""Tests for the IngestionSpec model."""

import json
import tempfile
from pathlib import Path

import pytest

from src.models.ingestion_spec import IngestionSpec


class TestIngestionSpec:
    def test_default_spec_structure(self):
        spec = IngestionSpec()
        raw = spec.to_dict()
        assert raw["type"] == "index_parallel"
        assert "ioConfig" in raw["spec"]
        assert "dataSchema" in raw["spec"]
        assert "tuningConfig" in raw["spec"]

    def test_set_datasource(self):
        spec = IngestionSpec()
        spec.datasource = "test_ds"
        assert spec.datasource == "test_ds"
        assert spec.data_schema["dataSource"] == "test_ds"

    def test_set_input_source(self):
        spec = IngestionSpec()
        spec.input_source = {"type": "http", "uris": ["http://example.com/data.json"]}
        assert spec.input_source["type"] == "http"
        assert len(spec.input_source["uris"]) == 1

    def test_set_input_format(self):
        spec = IngestionSpec()
        spec.input_format = {"type": "json"}
        assert spec.input_format["type"] == "json"

    def test_set_timestamp_spec(self):
        spec = IngestionSpec()
        spec.timestamp_spec = {"column": "ts", "format": "iso"}
        assert spec.timestamp_spec["column"] == "ts"

    def test_set_transforms(self):
        spec = IngestionSpec()
        spec.transforms = [
            {"type": "expression", "name": "full_name", "expression": "concat(first, last)"}
        ]
        assert len(spec.transforms) == 1
        assert spec.transforms[0]["name"] == "full_name"

    def test_set_filter(self):
        spec = IngestionSpec()
        spec.filter = {"type": "selector", "dimension": "country", "value": "US"}
        assert spec.filter["type"] == "selector"

    def test_clear_filter(self):
        spec = IngestionSpec()
        spec.filter = {"type": "selector", "dimension": "x", "value": "y"}
        spec.filter = None
        assert spec.filter is None

    def test_set_dimensions(self):
        spec = IngestionSpec()
        spec.dimensions = ["col1", "col2", {"name": "col3", "type": "long"}]
        assert len(spec.dimensions) == 3

    def test_set_metrics(self):
        spec = IngestionSpec()
        spec.metrics_spec = [{"type": "count", "name": "count"}]
        assert len(spec.metrics_spec) == 1

    def test_granularity_defaults(self):
        spec = IngestionSpec()
        assert spec.segment_granularity == "DAY"
        assert spec.query_granularity == "none"
        assert spec.rollup is False

    def test_set_partitions_spec(self):
        spec = IngestionSpec()
        spec.partitions_spec = {"type": "hashed", "targetRowsPerSegment": 5000000}
        assert spec.partitions_spec["type"] == "hashed"

    def test_append_to_existing(self):
        spec = IngestionSpec()
        spec.append_to_existing = True
        assert spec.append_to_existing is True

    def test_to_json_roundtrip(self):
        spec = IngestionSpec()
        spec.datasource = "roundtrip_test"
        spec.input_source = {"type": "inline", "data": "{}"}
        json_str = spec.to_json()
        data = json.loads(json_str)
        spec2 = IngestionSpec.from_dict(data)
        assert spec2.datasource == "roundtrip_test"

    def test_save_and_load(self, tmp_path):
        spec = IngestionSpec()
        spec.datasource = "file_test"
        path = tmp_path / "spec.json"
        spec.save(path)
        loaded = IngestionSpec.from_file(path)
        assert loaded.datasource == "file_test"

    def test_repr(self):
        spec = IngestionSpec()
        spec.datasource = "my_ds"
        spec.input_source = {"type": "http"}
        r = repr(spec)
        assert "my_ds" in r
        assert "http" in r
