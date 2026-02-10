#!/usr/bin/env python3
"""
Check the status of a submitted Druid ingestion task.

Polls the Druid Overlord for the current status of a task, optionally
waiting until the task completes.

Usage:
    # Check status once
    python scripts/check_task_status.py --task-id index_wikipedia_2024-01-01_abc123

    # Poll until complete (checks every 10 seconds)
    python scripts/check_task_status.py --task-id index_wikipedia_2024-01-01_abc123 --wait

    # Custom Druid URL and poll interval
    python scripts/check_task_status.py --task-id abc123 --druid-url http://druid:8888 --interval 5
"""

import argparse
import logging
import sys
import time
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(PROJECT_ROOT))

from src.client.druid_client import DruidClient, DruidError

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)-8s | %(message)s",
)
logger = logging.getLogger("task-status")

TASK_STATUS_ENDPOINT = "/druid/indexer/v1/task/{task_id}/status"

TERMINAL_STATUSES = {"SUCCESS", "FAILED"}


def check_status(client: DruidClient, task_id: str) -> dict:
    """Fetch the current status of a task.

    Args:
        client: DruidClient instance.
        task_id: The task ID to check.

    Returns:
        Task status dict from the Druid API.
    """
    path = TASK_STATUS_ENDPOINT.format(task_id=task_id)
    return client.get(path)


def main() -> int:
    parser = argparse.ArgumentParser(
        description=__doc__,
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    parser.add_argument("--task-id", "-t", required=True, help="Druid task ID to check.")
    parser.add_argument("--druid-url", default="http://localhost:8888", help="Druid Router URL.")
    parser.add_argument("--wait", "-w", action="store_true", help="Poll until the task completes.")
    parser.add_argument("--interval", "-i", type=int, default=10, help="Polling interval in seconds (default: 10).")
    parser.add_argument("--timeout", type=int, default=30, help="HTTP request timeout in seconds.")
    args = parser.parse_args()

    client = DruidClient(base_url=args.druid_url, timeout=args.timeout)

    try:
        while True:
            try:
                status_resp = check_status(client, args.task_id)
            except DruidError as e:
                logger.error("Failed to fetch task status: %s", e)
                return 1

            status_payload = status_resp.get("status", {})
            task_status = status_payload.get("statusCode", status_payload.get("status", "UNKNOWN"))
            duration = status_payload.get("duration", -1)

            logger.info("Task: %s | Status: %s | Duration: %s ms", args.task_id, task_status, duration)

            if task_status in TERMINAL_STATUSES:
                if task_status == "SUCCESS":
                    logger.info("Task completed successfully.")
                    return 0
                else:
                    logger.error("Task failed.")
                    return 1

            if not args.wait:
                return 0

            logger.info("Waiting %d seconds before next check...", args.interval)
            time.sleep(args.interval)

    finally:
        client.close()


if __name__ == "__main__":
    sys.exit(main())
