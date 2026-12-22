import argparse
import sys
from pathlib import Path
from typing import Optional

import google.auth.exceptions
from google.api_core.exceptions import GoogleAPICallError
from google.cloud import bigquery

from csv_validation import CsvValidationError, validate_csv_file


def load_csv_to_bigquery(
    file_path: Path,
    project: str,
    dataset: str,
    table: str,
    location: Optional[str] = None,
):
    if not file_path.is_file():
        raise FileNotFoundError(f"CSV file not found: {file_path}")

    validate_csv_file(file_path)

    client = bigquery.Client(project=project, location=location)
    destination = f"{project}.{dataset}.{table}"
    job_config = bigquery.LoadJobConfig(
        source_format=bigquery.SourceFormat.CSV,
        autodetect=True,
        write_disposition=bigquery.WriteDisposition.WRITE_APPEND,
    )

    with file_path.open("rb") as csv_file:
        job = client.load_table_from_file(
            csv_file,
            destination,
            job_config=job_config,
        )

    job.result()
    return job


def main() -> int:
    parser = argparse.ArgumentParser(
        description="Validate and append a local CSV file to a Google BigQuery table."
    )
    parser.add_argument("--file", required=True, type=Path, help="Path to the CSV file")
    parser.add_argument("--project", required=True, help="Google Cloud project ID")
    parser.add_argument("--dataset", required=True, help="BigQuery dataset ID")
    parser.add_argument("--table", required=True, help="BigQuery table ID")
    parser.add_argument(
        "--location",
        help="BigQuery job location, if different from the client's default",
    )
    args = parser.parse_args()

    try:
        job = load_csv_to_bigquery(
            args.file,
            args.project,
            args.dataset,
            args.table,
            args.location,
        )
    except CsvValidationError as exc:
        print("CSV validation failed:", file=sys.stderr)
        for issue in exc.issues:
            print(f" - {issue}", file=sys.stderr)
        return 1
    except (GoogleAPICallError, google.auth.exceptions.GoogleAuthError, OSError) as exc:
        print(f"BigQuery load failed: {exc}", file=sys.stderr)
        return 1

    destination = f"{args.project}.{args.dataset}.{args.table}"
    print(
        f"Loaded {job.output_rows} rows into {destination} "
        f"(job {job.job_id})."
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
