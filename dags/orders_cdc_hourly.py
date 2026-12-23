import logging
import sys
from datetime import datetime, timezone
from pathlib import Path

from airflow.decorators import dag, task
from airflow.models import Variable
from google.cloud import bigquery

PROJECT_ROOT = str(Path(__file__).resolve().parents[1])
if PROJECT_ROOT not in sys.path:
    sys.path.insert(0, PROJECT_ROOT)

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
        if not files:
            LOGGER.info("No incoming CDC CSV files in %s", input_dir)
            return []

        for file_path in files:
            validate_orders_cdc_file(file_path)

        client = bigquery.Client(project=project, location=location)
        archive_dir = input_dir / "archive"
        processed_count = 0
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
            processed_count += 1
            LOGGER.info("Merged and archived CDC file %s", file_path)

        return processed_count

    sync_orders()


orders_cdc_hourly()
