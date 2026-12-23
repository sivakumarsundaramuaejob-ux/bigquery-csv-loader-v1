import re
import shutil
from datetime import date, datetime
from decimal import Decimal, InvalidOperation
from pathlib import Path
from typing import Optional, Tuple

from google.cloud import bigquery

from csv_validation import validate_csv_file


ORDERS_CDC_COLUMNS = (
    "order_id",
    "customer_id",
    "order_date",
    "amount",
    "status",
    "time_created",
    "time_updated",
)

ORDERS_CDC_SCHEMA = (
    bigquery.SchemaField("order_id", "INT64", mode="REQUIRED"),
    bigquery.SchemaField("customer_id", "STRING"),
    bigquery.SchemaField("order_date", "DATE"),
    bigquery.SchemaField("amount", "NUMERIC"),
    bigquery.SchemaField("status", "STRING"),
    bigquery.SchemaField("time_created", "TIMESTAMP", mode="REQUIRED"),
    bigquery.SchemaField("time_updated", "TIMESTAMP", mode="REQUIRED"),
)

STAGING_TABLE = "_orders_cdc_stage"


def _parse_aware_timestamp(
    value: str, column: str
) -> Tuple[Optional[datetime], list[str]]:
    text = value.strip()
    if not text:
        return None, [f"{column} is required"]

    try:
        parsed = datetime.fromisoformat(text.replace("Z", "+00:00"))
    except ValueError:
        return None, [f"{column} must be an ISO 8601 timestamp"]

    if parsed.utcoffset() is None:
        return None, [f"{column} must include a timezone"]

    return parsed, []


def _validate_order_row(values: dict[str, str], _line_number: int) -> list[str]:
    issues = []

    order_id = values["order_id"].strip()
    if not order_id:
        issues.append("order_id is required")
    else:
        try:
            parsed_order_id = int(order_id)
        except ValueError:
            issues.append("order_id must be an integer")
        else:
            if str(parsed_order_id) != order_id:
                issues.append("order_id must use canonical integer format")
            if not -(2**63) <= parsed_order_id < 2**63:
                issues.append("order_id must fit in a BigQuery INT64")

    order_date = values["order_date"].strip()
    if not order_date:
        issues.append("order_date is required")
    else:
        try:
            parsed_date = date.fromisoformat(order_date)
        except ValueError:
            issues.append("order_date must use YYYY-MM-DD format")
        else:
            if parsed_date.isoformat() != order_date:
                issues.append("order_date must use YYYY-MM-DD format")

    amount = values["amount"].strip()
    if not amount:
        issues.append("amount is required")
    else:
        try:
            parsed_amount = Decimal(amount)
        except InvalidOperation:
            issues.append("amount must be a decimal number")
        else:
            if not parsed_amount.is_finite():
                issues.append("amount must be finite")
            else:
                normalized_amount = parsed_amount.normalize()
                if (
                    abs(parsed_amount) >= Decimal("1e29")
                    or normalized_amount.as_tuple().exponent < -9
                ):
                    issues.append(
                        "amount must fit BigQuery NUMERIC precision and scale"
                    )

    time_created, created_issues = _parse_aware_timestamp(
        values["time_created"], "time_created"
    )
    time_updated, updated_issues = _parse_aware_timestamp(
        values["time_updated"], "time_updated"
    )
    issues.extend(created_issues)
    issues.extend(updated_issues)
    if (
        time_created is not None
        and time_updated is not None
        and time_updated < time_created
    ):
        issues.append("time_updated cannot be earlier than time_created")

    return issues


def validate_orders_cdc_file(file_path: Path) -> None:
    validate_csv_file(
        file_path,
        expected_headers=ORDERS_CDC_COLUMNS,
        row_validator=_validate_order_row,
    )


def validate_orders_cdc_destination(project: str, dataset: str, table: str) -> None:
    if not re.fullmatch(r"[A-Za-z0-9-]+", project):
        raise ValueError("project must contain only letters, numbers, and hyphens")
    if not re.fullmatch(r"[A-Za-z0-9_]+", dataset):
        raise ValueError("dataset must contain only letters, numbers, and underscores")
    if not re.fullmatch(r"[A-Za-z0-9_]+", table):
        raise ValueError("table must contain only letters, numbers, and underscores")
    if table == STAGING_TABLE:
        raise ValueError(f"target table name cannot be {STAGING_TABLE}")


def _normalized_field_type(field_type: str) -> str:
    aliases = {
        "BOOLEAN": "BOOL",
        "FLOAT": "FLOAT64",
        "INTEGER": "INT64",
    }
    normalized = field_type.upper()
    return aliases.get(normalized, normalized)


def process_validated_orders_cdc_file(
    file_path: Path,
    archive_dir: Path,
    client: bigquery.Client,
    project: str,
    dataset: str,
    table: str,
    location: Optional[str] = None,
) -> Path:
    validate_orders_cdc_destination(project, dataset, table)
    if not file_path.is_file():
        raise FileNotFoundError(f"CDC file not found: {file_path}")

    archived_file = archive_dir / file_path.name
    if archived_file.exists():
        raise FileExistsError(f"Archive file already exists: {archived_file}")

    target_ref = f"{project}.{dataset}.{table}"
    staging_ref = f"{project}.{dataset}.{STAGING_TABLE}"
    target = f"`{target_ref}`"
    staging = f"`{staging_ref}`"

    create_target_sql = f"""
        CREATE TABLE IF NOT EXISTS {target} (
          order_id INT64 NOT NULL,
          customer_id STRING,
          order_date DATE,
          amount NUMERIC,
          status STRING,
          time_created TIMESTAMP NOT NULL,
          time_updated TIMESTAMP NOT NULL
        )
    """
    client.query(create_target_sql, location=location).result()
    existing_table = client.get_table(f"{project}.{dataset}.{table}")
    actual_schema = {
        field.name: (
            _normalized_field_type(field.field_type),
            field.mode.upper(),
        )
        for field in existing_table.schema
    }
    incompatible_fields = [
        field.name
        for field in ORDERS_CDC_SCHEMA
        if actual_schema.get(field.name, (None, None))[0]
        != _normalized_field_type(field.field_type)
    ]
    incompatible_fields.extend(
        name
        for name, (_, mode) in actual_schema.items()
        if name not in {field.name for field in ORDERS_CDC_SCHEMA}
        and mode == "REQUIRED"
    )
    if incompatible_fields:
        raise ValueError(
            f"Target table {project}.{dataset}.{table} has missing or "
            f"incompatible CDC columns: {', '.join(incompatible_fields)}"
        )

    job_config = bigquery.LoadJobConfig(
        source_format=bigquery.SourceFormat.CSV,
        skip_leading_rows=1,
        schema=list(ORDERS_CDC_SCHEMA),
        write_disposition=bigquery.WriteDisposition.WRITE_TRUNCATE,
    )
    with file_path.open("rb") as csv_file:
        load_job = client.load_table_from_file(
            csv_file,
            staging_ref,
            job_config=job_config,
            location=location,
        )
    load_job.result()

    merge_sql = f"""
        MERGE {target} AS T
        USING (
          SELECT * EXCEPT (row_num)
          FROM (
            SELECT
              *,
              ROW_NUMBER() OVER (
                PARTITION BY order_id
                ORDER BY time_updated DESC, time_created DESC
              ) AS row_num
            FROM {staging}
          )
          WHERE row_num = 1
        ) AS S
        ON T.order_id = S.order_id
        WHEN MATCHED AND (
          T.time_updated IS NULL OR S.time_updated > T.time_updated
        ) THEN
          UPDATE SET
            customer_id = S.customer_id,
            order_date = S.order_date,
            amount = S.amount,
            status = S.status,
            time_created = S.time_created,
            time_updated = S.time_updated
        WHEN NOT MATCHED THEN
          INSERT (
            order_id, customer_id, order_date, amount, status,
            time_created, time_updated
          )
          VALUES (
            S.order_id, S.customer_id, S.order_date,
            S.amount, S.status, S.time_created,
            S.time_updated
          )
    """
    client.query(merge_sql, location=location).result()

    client.delete_table(staging_ref, not_found_ok=True)
    archive_dir.mkdir(parents=True, exist_ok=True)
    shutil.move(str(file_path), str(archived_file))
    return archived_file
