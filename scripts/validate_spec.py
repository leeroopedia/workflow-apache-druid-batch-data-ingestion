#!/usr/bin/env python3
"""
Validate a Druid ingestion spec JSON file.

Performs structural validation on a native batch ingestion spec, checking
for required fields, valid values, and common configuration mistakes.

Usage:
    python scripts/validate_spec.py spec.json
    python scripts/validate_spec.py --strict spec.json
"""

import argparse
import json
import logging
import sys
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(PROJECT_ROOT))

from src.models.ingestion_spec import IngestionSpec

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)-8s | %(message)s",
)
logger = logging.getLogger("spec-validator")

VALID_INPUT_SOURCE_TYPES = {
    "http", "local", "inline", "s3", "google", "azure", "hdfs", "druid",
}

VALID_INPUT_FORMAT_TYPES = {
    "json", "csv", "tsv", "parquet", "orc", "avro_ocf", "avro_stream",
    "protobuf", "regex", "kafka", "kinesis",
}

VALID_GRANULARITIES = {
    "second", "minute", "five_minute", "ten_minute", "fifteen_minute",
    "thirty_minute", "hour", "six_hour", "day", "week", "month",
    "quarter", "year", "all", "none",
}


def validate_spec(spec: IngestionSpec, strict: bool = False) -> list[str]:
    """Validate an ingestion spec and return a list of issues.

    Args:
        spec: The IngestionSpec to validate.
        strict: If True, treat warnings as errors.

    Returns:
        List of error/warning messages.
    """
    issues: list[str] = []

    # Top-level type
    if spec.task_type not in ("index_parallel", "index"):
        issues.append(f"ERROR: Unexpected task type '{spec.task_type}' (expected 'index_parallel')")

    # Input source
    src_type = spec.input_source.get("type", "")
    if not src_type:
        issues.append("ERROR: Missing inputSource.type")
    elif src_type not in VALID_INPUT_SOURCE_TYPES:
        issues.append(f"WARNING: Uncommon inputSource type '{src_type}'")

    # Input format
    fmt_type = spec.input_format.get("type", "")
    if not fmt_type:
        issues.append("ERROR: Missing inputFormat.type")
    elif fmt_type not in VALID_INPUT_FORMAT_TYPES:
        issues.append(f"WARNING: Uncommon inputFormat type '{fmt_type}'")

    # Datasource
    if not spec.datasource:
        issues.append("ERROR: Missing dataSource name")

    # Timestamp spec
    if not spec.timestamp_spec.get("column"):
        issues.append("ERROR: Missing timestampSpec.column")

    # Granularity
    seg_gran = spec.segment_granularity.lower()
    if seg_gran not in VALID_GRANULARITIES:
        issues.append(f"WARNING: Unusual segmentGranularity '{spec.segment_granularity}'")

    # Dimensions
    if not spec.dimensions and not spec.dimensions_spec.get("useSchemaDiscovery"):
        if strict:
            issues.append("ERROR: No dimensions configured and schema discovery not enabled")
        else:
            issues.append("WARNING: No explicit dimensions (relying on auto-detection)")

    # Tuning config type
    tc_type = spec.tuning_config.get("type", "")
    if tc_type and tc_type != spec.task_type:
        issues.append(
            f"WARNING: tuningConfig.type '{tc_type}' does not match task type '{spec.task_type}'"
        )

    return issues


def main() -> int:
    parser = argparse.ArgumentParser(
        description=__doc__,
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    parser.add_argument("spec_file", help="Path to ingestion spec JSON file.")
    parser.add_argument(
        "--strict",
        action="store_true",
        default=False,
        help="Treat warnings as errors.",
    )
    args = parser.parse_args()

    spec_path = Path(args.spec_file)
    if not spec_path.exists():
        logger.error("File not found: %s", spec_path)
        return 1

    logger.info("Validating: %s", spec_path)
    spec = IngestionSpec.from_file(spec_path)
    issues = validate_spec(spec, strict=args.strict)

    errors = [i for i in issues if i.startswith("ERROR")]
    warnings = [i for i in issues if i.startswith("WARNING")]

    for issue in issues:
        if issue.startswith("ERROR"):
            logger.error(issue)
        else:
            logger.warning(issue)

    logger.info("-" * 40)
    logger.info("Validation complete: %d errors, %d warnings", len(errors), len(warnings))

    if errors:
        return 1
    if warnings and args.strict:
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
