"""Tests for the SampleResponse model."""

import pytest

from src.models.sample_response import SampleEntry, SampleResponse


class TestSampleEntry:
    def test_from_dict_basic(self):
        entry = SampleEntry.from_dict({
            "input": {"raw": "hello world"},
            "parsed": {"col1": "hello", "col2": "world"},
        })
        assert entry.input == {"raw": "hello world"}
        assert entry.parsed == {"col1": "hello", "col2": "world"}
        assert entry.unparseable is False
        assert entry.error is None

    def test_from_dict_error(self):
        entry = SampleEntry.from_dict({
            "input": {"raw": "bad data"},
            "unparseable": True,
            "error": "Parse error",
        })
        assert entry.unparseable is True
        assert entry.error == "Parse error"


class TestSampleResponse:
    def _make_response(self) -> SampleResponse:
        return SampleResponse.from_dict({
            "data": [
                {"input": {"raw": "a"}, "parsed": {"col1": "a", "col2": 1}},
                {"input": {"raw": "b"}, "parsed": {"col1": "b", "col2": 2}},
                {"input": {"raw": "bad"}, "unparseable": True, "error": "fail"},
            ],
            "logicalSegmentSchema": [
                {"name": "col1", "type": "STRING"},
                {"name": "col2", "type": "LONG"},
            ],
            "numRowsRead": 3,
            "numRowsIndexed": 2,
        })

    def test_from_dict(self):
        resp = self._make_response()
        assert len(resp.data) == 3
        assert resp.num_rows_read == 3
        assert resp.num_rows_indexed == 2

    def test_column_names(self):
        resp = self._make_response()
        assert resp.column_names == ["col1", "col2"]

    def test_column_types(self):
        resp = self._make_response()
        assert resp.column_types == {"col1": "STRING", "col2": "LONG"}

    def test_parsed_rows(self):
        resp = self._make_response()
        rows = resp.parsed_rows
        assert len(rows) == 2
        assert rows[0] == {"col1": "a", "col2": 1}

    def test_error_count(self):
        resp = self._make_response()
        assert resp.error_count == 1

    def test_get_cache_rows(self):
        resp = self._make_response()
        cache = resp.get_cache_rows()
        assert len(cache) == 2
        # Cache rows merge input and parsed
        assert "raw" in cache[0]
        assert "col1" in cache[0]

    def test_get_cache_rows_max(self):
        resp = self._make_response()
        cache = resp.get_cache_rows(max_rows=1)
        assert len(cache) == 1

    def test_summary(self):
        resp = self._make_response()
        s = resp.summary()
        assert "Rows read: 3" in s
        assert "col1" in s
        assert "Parse errors: 1" in s
