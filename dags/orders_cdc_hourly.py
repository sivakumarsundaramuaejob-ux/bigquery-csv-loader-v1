import logging
import sys
from datetime import datetime, timezone
from pathlib import Path

from airflow.decorators import dag, task
from airflow.models import Variable
from airflow.operators.python import get_current_context
from google.cloud import bigquery

PROJECT_ROOT = str(Path(__file__).resolve().parents[1])
if PROJECT_ROOT not in sys.path:
    sys.path.insert(0, PROJECT_ROOT)

from csv_validation import CsvValidationError  # noqa: E402
from metadata_store import (  # noqa: E402
    finish_pipeline_run,
    record_lineage_edge,
    record_validation_result,
    set_source_file_count,
    start_pipeline_run,
    sync_catalog_asset,
)
from orders_cdc import (  # noqa: E402
    process_validated_orders_cdc_file,
    validate_orders_cdc_destination,
    validate_orders_cdc_file,
)

LOGGER = logging.getLogger(__name__)


@dag(
    dag_id="orders_cdc_hourly",
    description="Merge incremental order CSV files into BigQuery every hour.",
    schedule="@hourly",
    start_date=datetime(2025, 1, 1, tzinfo=timezone.utc),
    catchup=False,
    max_active_runs=1,
    tags=["bigquery", "cdc", "orders"],
)
def orders_cdc_hourly():
    @task
    def sync_orders() -> int:
        context = get_current_context()
        airflow_run_id = context.get("run_id")
        metadata_run_id = start_pipeline_run(
            str(airflow_run_id) if airflow_run_id is not None else None
        )
        processed_count = 0

        try:
            input_dir_value = Variable.get("orders_cdc_input_dir", default_var=None)
            project = Variable.get("orders_cdc_project", default_var=None)
            dataset = Variable.get("orders_cdc_dataset", default_var=None)
            table = Variable.get("orders_cdc_table", default_var="orders_cdc")
            location = Variable.get("orders_cdc_location", default_var="") or None

            if not input_dir_value:
                raise ValueError("Airflow Variable orders_cdc_input_dir is required")
            if not project or not dataset:
                raise ValueError(
                    "Airflow Variables orders_cdc_project and "
                    "orders_cdc_dataset are required"
                )

            validate_orders_cdc_destination(project, dataset, table)
            input_dir = Path(input_dir_value).expanduser()
            if not input_dir.is_dir():
                raise FileNotFoundError(
                    f"CDC input directory does not exist: {input_dir}"
                )

            files = sorted(path for path in input_dir.glob("*.csv") if path.is_file())
            set_source_file_count(metadata_run_id, len(files))
            if not files:
                LOGGER.info("No incoming CDC CSV files in %s", input_dir)
                finish_pipeline_run(metadata_run_id, "success")
                return 0

            for file_path in files:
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
                record_validation_result(
                    metadata_run_id, file_path.name, passed=True
                )

            client = bigquery.Client(project=project, location=location)
            archive_dir = input_dir / "archive"
            target_asset = f"bigquery://{project}.{dataset}.{table}"
            for file_path in files:
                process_validated_orders_cdc_file(
                    file_path=file_path,
                    archive_dir=archive_dir,
                    client=client,
                    project=project,
                    dataset=dataset,
                    table=table,
                    location=location,
                )
                source_asset = f"file://{file_path.name}"
                staging_asset = (
                    f"bigquery://{project}.{dataset}._orders_cdc_stage"
                )
                record_lineage_edge(
                    metadata_run_id,
                    source_asset,
                    staging_asset,
                    "Load validated CSV into BigQuery staging table",
                )
                record_lineage_edge(
                    metadata_run_id,
                    staging_asset,
                    target_asset,
                    "MERGE latest row per order_id using time_updated",
                )
                processed_count += 1
                LOGGER.info("Merged and archived CDC file %s", file_path)

            target_table = client.get_table(f"{project}.{dataset}.{table}")
            sync_catalog_asset(
                project,
                dataset,
                table,
                target_table.description,
                target_table.schema,
            )
            finish_pipeline_run(
                metadata_run_id,
                "success",
                files_processed=processed_count,
            )
            return processed_count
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

    sync_orders()


orders_cdc_hourly()
