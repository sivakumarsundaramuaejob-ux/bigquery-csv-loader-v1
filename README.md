# BigQuery CSV Loader (V1)

A small command-line pipeline that loads a local CSV file into a Google BigQuery
table. The CLI uses Application Default Credentials (ADC), autodetects the table
schema, and appends rows. An optional Airflow DAG provides hourly CDC processing
for large order files; see [Hourly order CDC with Airflow](#hourly-order-cdc-with-airflow).

## Setup

Use Python 3.11 or newer. From Terminal, first change to the repository
directory, then run:

```bash
python3 --version
python3 -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements.txt
gcloud auth application-default login
```

The authenticated identity needs permission to create load jobs in the project
and to create or append to tables in the destination dataset (for example,
BigQuery Job User on the project and BigQuery Data Editor on the dataset).

## Run

Run this from the repository directory with an active GCP project and dataset.
Replace the placeholder values with your own IDs:

```bash
python load_to_bigquery.py \
  --file ./sample_data.csv \
  --project YOUR_GCP_PROJECT \
  --dataset YOUR_BIGQUERY_DATASET \
  --table YOUR_BIGQUERY_TABLE
```

`sample_data.csv` contains five synthetic order records to try the pipeline.
Replace it with your own CSV file when ready.

## Data quality validation

Before creating a BigQuery client or submitting a load job, the local CSV
validation checks that:

- The file is UTF-8 CSV with a header and at least one data row.
- Header names are nonblank, unique (case-insensitive), and have no surrounding
  whitespace.
- Every data row has the same number of columns as the header, and blank rows
  are rejected.

For the CLI, detected issues are printed to stderr and the load stops before
contacting BigQuery. Blank individual field values are allowed; this
schema-agnostic validation does not enforce data types or business rules.

## Hourly order CDC with Airflow

The hourly Airflow DAG processes incremental order CSV files from a local
folder on the Airflow machine. `order_id` is the record key. Each file must
have this exact header and column order:

```text
order_id,customer_id,order_date,amount,status,time_created,time_updated
```

`time_created` and `time_updated` must be ISO 8601 timestamps with a timezone,
for example `2026-03-14T09:00:00Z`. The CDC validation also checks that
`order_id` is an integer, `order_date` is a valid `YYYY-MM-DD` date, `amount`
is a finite decimal, and `time_updated` is not earlier than `time_created`.

The DAG validates every incoming file before contacting BigQuery. It loads
each file with a BigQuery CSV load job into a staging table, then merges the
latest row for each `order_id` into the target. Existing rows are updated only
when the incoming `time_updated` is newer; older or equal timestamps are
ignored. Files are moved into an `archive/` subfolder only after the load and
merge succeed. Replaying a file is safe for the target data, and no delete
events are inferred from missing rows. This works with large files without
loading the entire CSV into Python memory.

The DAG creates the target table if it does not exist. The target schema is specific to the orders columns shown above; choose a new
table such as `orders_cdc` rather than pointing it at an incompatible existing
table.
The staging table is `_orders_cdc_stage`; it is removed after a successful
merge and overwritten when a failed file is retried.

### Configure and run locally

Both of the previously used Google Cloud projects are shut down and pending
deletion. Use an active project and dataset; do not enable billing unless you
choose to. Airflow needs access to the local input directory and Google
Application Default Credentials.

From the project directory, create a Python 3.11 environment and install
Airflow using its matching constraints file:

```bash
python3.11 -m venv .airflow-venv
source .airflow-venv/bin/activate
python -m pip install "apache-airflow==2.10.5" \
  "google-cloud-bigquery>=3.25.0,<4.0.0" \
  --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-2.10.5/constraints-3.11.txt"
gcloud auth application-default login
mkdir -p data/orders_cdc/incoming
cp sample_orders_cdc.csv data/orders_cdc/incoming/orders_cdc_sample.csv
export AIRFLOW_HOME="$PWD/.airflow"
export AIRFLOW__CORE__DAGS_FOLDER="$PWD/dags"
airflow standalone
```

In another Terminal window, from the same project directory and with the
Airflow environment activated, configure the DAG:

```bash
airflow variables set orders_cdc_input_dir "$PWD/data/orders_cdc/incoming"
airflow variables set orders_cdc_project "YOUR_ACTIVE_GCP_PROJECT"
airflow variables set orders_cdc_dataset "YOUR_BIGQUERY_DATASET"
airflow variables set orders_cdc_table "orders_cdc"
```

The DAG ID is `orders_cdc_hourly`; it runs once per hour in UTC. The input
directory must be visible to the Airflow task worker. For a multi-worker
deployment, use a shared mounted directory. Drop only complete CSV files into
the directory; the DAG processes `*.csv` files and archives completed files.
If the BigQuery dataset is in a non-default location, optionally set
`orders_cdc_location` to that location.
The included `sample_orders_cdc.csv` has two versions of order `1001` to
demonstrate keeping the newest update.

```mermaid
flowchart LR
    schedule["Airflow schedule<br/>every hour (UTC)"]
    files["Incoming incremental CSV files<br/>local shared folder"]
    validate["Validate structure and order fields"]
    stage["BigQuery staging table<br/>load job; one file at a time"]
    merge["MERGE by order_id<br/>keep newest time_updated"]
    target["BigQuery orders_cdc table"]
    archive["Archive successful files"]
    schedule --> files --> validate --> stage --> merge --> target
    merge --> archive
```

### Validation flow

```mermaid
flowchart TD
    source["Local CSV file"]
    exists{"Does the file exist?"}
    validator["CSV validation<br/>generic and CDC-specific checks"]
    checks["Check CSV syntax and UTF-8<br/>Check exact orders header<br/>Check order_id, dates, amount, and timestamps<br/>Check row widths and blank rows"]
    issues{"Any validation issues?"}
    reject["Report validation error<br/>Fail run; do not submit load job"]
    pass["Validation passes"]
    load["Create BigQuery client<br/>Submit load job"]

    source --> exists
    exists -- No --> reject
    exists -- Yes --> validator
    validator --> checks
    checks --> issues
    issues -- Yes --> reject
    issues -- No --> pass
    pass --> load
```

## Data flow

```mermaid
flowchart TD
    input["Local CSV and CLI arguments"]
    validate{"Does the CSV pass local validation?"}
    credentials["Application Default Credentials"]
    client["Create BigQuery client"]
    config["Configure CSV load job<br/>Autodetect schema; append rows"]
    destination["Submit file to project.dataset.table<br/>BigQuery creates the table if needed"]
    wait["Wait for the load job to finish"]
    success["Print rows loaded and job ID<br/>Exit 0"]
    failure["Print error to stderr<br/>Exit nonzero"]

    input --> validate
    validate -- No --> failure
    validate -- Yes --> client
    credentials --> client
    client --> config
    config --> destination
    destination --> wait
    wait --> success
    client -. Authentication or API error .-> failure
    destination -. API error .-> failure
    wait -. Load job error .-> failure
```

## Data lineage

This table-level graph shows where the data comes from, how it is loaded, and
where it lands:

```mermaid
flowchart LR
    source["Source<br/>Local CSV file"]
    options["Run options<br/>project, dataset, table<br/>optional location"]
    auth["Authentication<br/>Application Default Credentials"]
    loader["Process<br/>load_to_bigquery.py<br/>validate CSV and submit job"]
    job["BigQuery load job<br/>CSV; autodetect schema<br/>append rows"]
    target["Target<br/>project.dataset.table<br/>created if missing"]
    result["Run result<br/>job ID and rows loaded<br/>printed to stdout"]

    source --> loader
    options --> loader
    auth --> loader
    loader --> job
    job --> target
    job --> result
```

The loader does not transform CSV values or persist lineage metadata; the job
ID and row count are reported when the load completes.

Optionally pass `--location` when the dataset is in a specific BigQuery
location, such as `US` or `europe-west1`.

The load is an append operation. Re-running the command loads the rows again;
V1 does not deduplicate records or provide overwrite behavior.
