"""Sample data caching for consistent previews across pipeline steps.

The Druid sampler re-reads the source for each API call. To provide
consistent previews across steps (especially for remote sources), we
cache a subset of rows from the initial connect/parse response and
re-use them as inline data for subsequent sampling phases.

This matches the caching strategy used by the Druid web console
(getCacheRowsFromSampleResponse in sampler.ts).
"""

from __future__ import annotations

import logging
from typing import Any, Optional

from src.models.sample_response import SampleResponse

logger = logging.getLogger(__name__)

MAX_CACHE_ROWS = 20


class SampleCache:
    """Manages cached sample rows across pipeline steps.

    The cache stores a compact subset of rows from the initial sample,
    which are re-used as inline JSON data for subsequent sampler calls.
    This ensures that all preview steps show consistent data.
    """

    def __init__(self) -> None:
        self._rows: list[dict[str, Any]] = []

    @property
    def rows(self) -> list[dict[str, Any]]:
        """Return the cached rows."""
        return self._rows

    @property
    def is_populated(self) -> bool:
        """True if the cache has been populated with rows."""
        return len(self._rows) > 0

    def populate_from_response(self, response: SampleResponse) -> None:
        """Extract and cache rows from a sample response.

        Combines input and parsed fields for each row, up to MAX_CACHE_ROWS.

        Args:
            response: SampleResponse from a connect or parser phase.
        """
        self._rows = response.get_cache_rows(max_rows=MAX_CACHE_ROWS)
        logger.info("Cached %d rows for subsequent pipeline steps", len(self._rows))

    def populate_from_rows(self, rows: list[dict[str, Any]]) -> None:
        """Directly set cached rows.

        Args:
            rows: Pre-built list of row dicts.
        """
        self._rows = rows[:MAX_CACHE_ROWS]
        logger.info("Cached %d rows (direct)", len(self._rows))

    def clear(self) -> None:
        """Clear all cached rows."""
        self._rows = []
