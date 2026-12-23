import argparse
import logging
import os
import sys
from pathlib import Path
from typing import Optional, Tuple

import google.auth.exceptions
from google.api_core.exceptions import GoogleAPICallError
from google.cloud import bigquery

from csv_validation import CsvValidationError
from metadata_store import (
    finish_pipeline_run,
    record_lineage_edge,
    record_validation_result,
    set_source_file_count,
    start_pipeline_run,
    sync_catalog_asset,
)
from orders_cdc import (
    STAGING_TABLE,
    process_validated_orders_cdc_file,
    validate_orders_cdc_destination,
    validate_orders_cdc_file,
)

LOGGER = logging.getLogger(__name__)
DEFAULT_INPUT_DIR = Path("data/orders_cdc/incoming")


def resolve_input_file(file_name: str) -> Path:
    requested_path = Path(file_name).expanduser()
    if requested_path.is_file():
        return requested_path.resolve()

    input_dir = Path(
        os.environ.get("ORDERS_CDC_INPUT_DIR", str(DEFAULT_INPUT_DIR))
    ).expanduser()
    if len(requested_path.parts) == 1:
        candidate = input_dir / requested_path
        if candidate.is_file():
            return candidate.resolve()

    raise FileNotFoundError(
        f"CSV file not found: {file_name}. For a filename without a path, "
        f"check ORDERS_CDC_INPUT_DIR ({input_dir})."
    )


def parse_target_table(target: str) -> Tuple[str, str, str]:
    parts = target.split(".")
    if len(parts) != 3:
        raise ValueError(
            "Target must be a fully qualified BigQuery table: "
            "project.dataset.table"
        )
    project, dataset, table = parts
    validate_orders_cdc_destination(project, dataset, table)
    return project, dataset, table


def replicate_orders_file(
    file_name: str,
    target: str,
    location: Optional[str] = None,
) -> Path:
    metadata_run_id = start_pipeline_run("local-cli")
    processed_count = 0

    try:
        set_source_file_count(metadata_run_id, 1)
        file_path = resolve_input_file(file_name)
        project, dataset, table = parse_target_table(target)
        location = location or os.environ.get("ORDERS_CDC_LOCATION") or None

        try:
            validate_orders_cdc_file(file_path)
        except CsvValidationError as exc:
            record_validation_result(
                metadata_run_id,
                file_path.name,
                passed=False,
                issues=exc.issues,
            )
            raise
        record_validation_result(metadata_run_id, file_path.name, passed=True)

        client = bigquery.Client(project=project, location=location)
        target_asset = f"bigquery://{project}.{dataset}.{table}"
        staging_asset = f"bigquery://{project}.{dataset}.{STAGING_TABLE}"
        archived_file = process_validated_orders_cdc_file(
            file_path=file_path,
            archive_dir=file_path.parent / "archive",
            client=client,
            project=project,
            dataset=dataset,
            table=table,
            location=location,
        )
        record_lineage_edge(
            metadata_run_id,
            f"file://{file_path.name}",
            staging_asset,
            "Load validated CSV into BigQuery staging table",
        )
        record_lineage_edge(
            metadata_run_id,
            staging_asset,
            target_asset,
            "MERGE latest row per order_id using time_updated",
        )
        processed_count = 1

        target_table = client.get_table(f"{project}.{dataset}.{table}")
        sync_catalog_asset(
            project,
            dataset,
            table,
            target_table.description,
            target_table.schema,
        )
        finish_pipeline_run(
            metadata_run_id, "success", files_processed=processed_count
        )
        return archived_file
    except Exception as exc:
        try:
            finish_pipeline_run(
                metadata_run_id,
                "failed",
                files_processed=processed_count,
                error_message=str(exc),
            )
        except Exception:
            LOGGER.exception(
                "Unable to record failure for metadata run %s",
                metadata_run_id,
            )
        raise


def main() -> int:
    parser = argparse.ArgumentParser(
        description=(
            "Validate and CDC-merge one order CSV into a BigQuery table. "
            "The command starts replication immediately."
        )
    )
    parser.add_argument(
        "file",
        help=(
            "CSV file path or filename in ORDERS_CDC_INPUT_DIR "
            "(default: data/orders_cdc/incoming)"
        ),
    )
    parser.add_argument(
        "target",
        help="Fully qualified BigQuery target: project.dataset.table",
    )
    parser.add_argument(
        "--location",
        default=os.environ.get("ORDERS_CDC_LOCATION"),
        help="BigQuery job location; defaults to ORDERS_CDC_LOCATION",
    )
    args = parser.parse_args()

    try:
        archived_file = replicate_orders_file(
            args.file, args.target, location=args.location
        )
    except CsvValidationError as exc:
        print("CDC validation failed:", file=sys.stderr)
        for issue in exc.issues:
            print(f" - {issue}", file=sys.stderr)
        return 1
    except (
        GoogleAPICallError,
        google.auth.exceptions.GoogleAuthError,
        OSError,
        ValueError,
    ) as exc:
        print(f"CDC replication failed: {exc}", file=sys.stderr)
        return 1

    print(f"Replicated {args.file} into {args.target}.")
    print(f"Archived source file at {archived_file}.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
