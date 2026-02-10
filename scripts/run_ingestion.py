#!/usr/bin/env python3
"""
Run the Apache Druid batch data ingestion pipeline.

This script executes the 11-step batch ingestion workflow, either in live mode
(connecting to a Druid cluster) or dry-run mode (generating the ingestion spec).

Usage:
    # Dry-run: generate spec from config without submitting
    python scripts/run_ingestion.py --config config/pipeline_config.yaml --dry-run

    # Live: connect to Druid, sample data, and submit the ingestion task
    python scripts/run_ingestion.py --config config/pipeline_config.yaml

    # Override Druid URL from the command line
    python scripts/run_ingestion.py --config config/pipeline_config.yaml --druid-url http://druid-router:8888

    # Save the generated spec to a file
    python scripts/run_ingestion.py --config config/pipeline_config.yaml --dry-run --output-spec spec.json
"""

import argparse
import json
import logging
import sys
from pathlib import Path

# Add project root to path for imports
PROJECT_ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(PROJECT_ROOT))

from src.models.pipeline_config import PipelineConfig
from src.pipeline import BatchIngestionPipeline

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)-8s | %(name)s | %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
logger = logging.getLogger("druid-batch-ingestion")


def main() -> int:
    parser = argparse.ArgumentParser(
        description=__doc__,
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    parser.add_argument(
        "--config", "-c",
        required=True,
        help="Path to the pipeline configuration YAML file.",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        default=False,
        help="Generate the ingestion spec without submitting to Druid.",
    )
    parser.add_argument(
        "--druid-url",
        default=None,
        help="Override the Druid Router URL (e.g., http://localhost:8888).",
    )
    parser.add_argument(
        "--output-spec", "-o",
        default=None,
        help="Write the final ingestion spec JSON to this file.",
    )
    parser.add_argument(
        "--verbose", "-v",
        action="store_true",
        default=False,
        help="Enable debug logging.",
    )
    args = parser.parse_args()

    if args.verbose:
        logging.getLogger().setLevel(logging.DEBUG)

    # Load configuration
    config_path = Path(args.config)
    if not config_path.exists():
        logger.error("Configuration file not found: %s", config_path)
        return 1

    logger.info("Loading pipeline configuration from %s", config_path)
    config = PipelineConfig.from_yaml(config_path)

    if args.druid_url:
        config.druid_url = args.druid_url

    # Run pipeline
    mode = "dry-run" if args.dry_run else "live"
    logger.info("Starting batch ingestion pipeline in %s mode", mode)
    logger.info("Druid URL: %s", config.druid_url)
    logger.info("Source type: %s", config.source.type)
    logger.info("Target datasource: %s", config.publication.datasource)

    pipeline = BatchIngestionPipeline(config=config, dry_run=args.dry_run)
    result = pipeline.run()

    # Report results
    logger.info("-" * 60)
    if result.success:
        if result.task_id:
            logger.info("Task submitted successfully!")
            logger.info("Task ID: %s", result.task_id)
        else:
            logger.info("Dry-run completed successfully.")
    else:
        logger.error("Pipeline failed with errors:")
        for err in result.errors:
            logger.error("  - %s", err)

    # Output step results summary
    logger.info("-" * 60)
    logger.info("Step Results Summary:")
    for sr in result.step_results:
        status = "OK"
        if sr.sample_response and sr.sample_response.error_count > 0:
            status = f"WARN ({sr.sample_response.error_count} parse errors)"
        logger.info("  [%s] %s", status, sr.step_name)

    # Save spec if requested
    if args.output_spec:
        output_path = Path(args.output_spec)
        result.spec.save(output_path)
        logger.info("Ingestion spec written to %s", output_path)
    elif args.dry_run:
        print("\n--- Generated Ingestion Spec ---")
        print(result.spec.to_json(indent=2))

    return 0 if result.success else 1


if __name__ == "__main__":
    sys.exit(main())
