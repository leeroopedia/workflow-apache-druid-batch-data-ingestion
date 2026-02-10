"""Tests for the batch ingestion pipeline (dry-run mode)."""

import pytest

from src.models.pipeline_config import PipelineConfig
from src.pipeline import BatchIngestionPipeline


class TestBatchIngestionPipeline:
    def _make_config(self) -> PipelineConfig:
        return PipelineConfig.from_dict({
            "druid_url": "http://localhost:8888",
            "source": {
                "type": "http",
                "uris": ["https://druid.apache.org/data/wikipedia.json.gz"],
            },
            "format": {"type": "json"},
            "timestamp": {"column": "__time", "format": "auto"},
            "transforms": [],
            "schema": {
                "dimensions": ["channel", "user"],
                "metrics": [{"type": "count", "name": "count"}],
                "rollup": False,
                "query_granularity": "none",
            },
            "partitioning": {
                "segment_granularity": "DAY",
                "type": "dynamic",
            },
            "publication": {
                "datasource": "wikipedia_test",
                "append": False,
            },
        })

    def test_dry_run_succeeds(self):
        config = self._make_config()
        pipeline = BatchIngestionPipeline(config=config, dry_run=True)
        result = pipeline.run()
        assert result.dry_run is True
        assert result.success is True
        assert result.spec.datasource == "wikipedia_test"

    def test_dry_run_spec_structure(self):
        config = self._make_config()
        pipeline = BatchIngestionPipeline(config=config, dry_run=True)
        result = pipeline.run()
        spec = result.spec.to_dict()
        assert spec["type"] == "index_parallel"
        assert spec["spec"]["ioConfig"]["inputSource"]["type"] == "http"
        assert spec["spec"]["dataSchema"]["dataSource"] == "wikipedia_test"
        assert spec["spec"]["dataSchema"]["timestampSpec"]["column"] == "__time"

    def test_dry_run_with_transforms(self):
        config = self._make_config()
        config.transforms = []
        pipeline = BatchIngestionPipeline(config=config, dry_run=True)
        result = pipeline.run()
        assert result.success is True

    def test_dry_run_with_filter(self):
        config = self._make_config()
        from src.models.pipeline_config import FilterConfig
        config.filter = FilterConfig(type="selector", dimension="channel", value="#en.wikipedia")
        pipeline = BatchIngestionPipeline(config=config, dry_run=True)
        result = pipeline.run()
        assert result.success is True
        spec = result.spec.to_dict()
        assert spec["spec"]["dataSchema"]["transformSpec"]["filter"]["type"] == "selector"

    def test_step_results_populated(self):
        config = self._make_config()
        pipeline = BatchIngestionPipeline(config=config, dry_run=True)
        result = pipeline.run()
        # In dry-run mode, we still get step results (without sample responses)
        assert len(result.step_results) > 0
        step_names = [sr.step_name for sr in result.step_results]
        assert "Source Connection" in step_names
        assert "Data Parsing" in step_names
        assert "Spec Review and Submission" in step_names
