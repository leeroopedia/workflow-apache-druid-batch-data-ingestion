"""Low-level HTTP client for the Druid API.

Handles authentication, base URL management, and error extraction
for all Druid REST endpoints used by the batch ingestion pipeline.
"""

from __future__ import annotations

import logging
from typing import Any, Optional

import requests

logger = logging.getLogger(__name__)


class DruidError(Exception):
    """Error returned by the Druid API.

    Attributes:
        status_code: HTTP status code from the response.
        error_message: Human-readable error message extracted from the response body.
    """

    def __init__(self, status_code: int, error_message: str) -> None:
        self.status_code = status_code
        self.error_message = error_message
        super().__init__(f"Druid API error (HTTP {status_code}): {error_message}")


class DruidClient:
    """HTTP client for Apache Druid REST APIs.

    Args:
        base_url: Base URL of the Druid Router (e.g., "http://localhost:8888").
        timeout: Default request timeout in seconds.
        auth: Optional (username, password) tuple for basic auth.
    """

    def __init__(
        self,
        base_url: str = "http://localhost:8888",
        timeout: int = 30,
        auth: Optional[tuple[str, str]] = None,
    ) -> None:
        self.base_url = base_url.rstrip("/")
        self.timeout = timeout
        self._session = requests.Session()
        if auth:
            self._session.auth = auth
        self._session.headers.update({
            "Content-Type": "application/json",
            "Accept": "application/json",
        })

    def post(self, path: str, json_body: Any, timeout: Optional[int] = None) -> Any:
        """Send a POST request to Druid and return the JSON response.

        Args:
            path: API path (e.g., "/druid/indexer/v1/task").
            json_body: Request body as a JSON-serializable object.
            timeout: Optional override for request timeout.

        Returns:
            Parsed JSON response body.

        Raises:
            DruidError: If the API returns a non-2xx status code.
            requests.exceptions.ConnectionError: If the Druid server is unreachable.
        """
        url = f"{self.base_url}{path}"
        logger.debug("POST %s", url)
        resp = self._session.post(url, json=json_body, timeout=timeout or self.timeout)
        if not resp.ok:
            error_msg = self._extract_error(resp)
            raise DruidError(resp.status_code, error_msg)
        return resp.json()

    def get(self, path: str, params: Optional[dict[str, str]] = None) -> Any:
        """Send a GET request to Druid and return the JSON response.

        Args:
            path: API path.
            params: Optional query parameters.

        Returns:
            Parsed JSON response body.

        Raises:
            DruidError: If the API returns a non-2xx status code.
        """
        url = f"{self.base_url}{path}"
        logger.debug("GET %s", url)
        resp = self._session.get(url, params=params, timeout=self.timeout)
        if not resp.ok:
            error_msg = self._extract_error(resp)
            raise DruidError(resp.status_code, error_msg)
        return resp.json()

    @staticmethod
    def _extract_error(resp: requests.Response) -> str:
        """Extract a human-readable error message from a Druid error response."""
        try:
            body = resp.json()
            if isinstance(body, dict):
                # Druid error format: {"error": "...", "errorMessage": "..."}
                return body.get("errorMessage") or body.get("error") or resp.text
        except (ValueError, KeyError):
            pass
        return resp.text[:500]

    def close(self) -> None:
        """Close the underlying HTTP session."""
        self._session.close()

    def __enter__(self) -> DruidClient:
        return self

    def __exit__(self, *exc: Any) -> None:
        self.close()
