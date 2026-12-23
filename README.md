# BigQuery Data Pipeline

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
Application Default Credentials. It also writes pipeline run, validation,
lineage, and catalog metadata to a local SQLite database by default.

From the project directory, create a Python 3.11 environment and install
Airflow using its matching constraints file:

```bash
python3.11 -m venv .airflow-venv
source .airflow-venv/bin/activate
python -m pip install "apache-airflow==2.10.5" \
  "google-cloud-bigquery>=3.25.0,<4.0.0" \
  --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-2.10.5/constraints-3.11.txt"
python -m pip install -r requirements.txt \
  --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-2.10.5/constraints-3.11.txt"
gcloud auth application-default login
mkdir -p data/orders_cdc/incoming
cp sample_orders_cdc.csv data/orders_cdc/incoming/orders_cdc_sample.csv
export AIRFLOW_HOME="$PWD/.airflow"
export AIRFLOW__CORE__DAGS_FOLDER="$PWD/dags"
export PIPELINE_METADATA_URL="sqlite:///$PWD/pipeline_metadata.db"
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

### Run one file with the local CDC agent

The deterministic local CLI, [cdc_agent.py](./cdc_agent.py), accepts a CSV
filename or path and a fully qualified BigQuery table. It immediately
validates and CDC-merges the file using `order_id` and `time_updated`; it does
not infer a schema or use an AI model. Configure Google ADC and use an active
GCP project with BigQuery permissions and an existing dataset first. From the
repository directory:

```bash
export ORDERS_CDC_INPUT_DIR="$PWD/data/orders_cdc/incoming"
export PIPELINE_METADATA_URL="sqlite:///$PWD/pipeline_metadata.db"
python cdc_agent.py orders_cdc_sample.csv YOUR_GCP_PROJECT.YOUR_DATASET.orders_cdc
```

For a complete path, pass the path instead of the filename. A filename is
resolved from `ORDERS_CDC_INPUT_DIR` (default:
`data/orders_cdc/incoming`). The command writes validation, run, lineage, and
catalog metadata to the same store as the dashboard, then archives a
successfully merged input file under `archive/`. Add `--location US` (or your
dataset location) when needed. The input must use the exact orders CDC schema
described above; this agent is not the generic append loader.

### Pipeline metadata and dashboard

The Airflow task writes these records to the metadata database:

- `pipeline_runs`: Airflow run or local CLI trigger ID, status, timestamps, file
  counts, and errors.
- `validation_results`: per-file pass/fail results and validation issues.
- `lineage_edges`: source CSV to BigQuery staging and staging to target edges.
- `catalog_assets` and `catalog_columns`: synced BigQuery table/column schema,
  descriptions, and editable tags.

The [Streamlit dashboard](./dashboard.py) displays recent runs, validation
results, a lineage graph, and a searchable catalog. Catalog descriptions and
column tags can be edited in the dashboard and are preserved when the BigQuery
schema is synced again.

Keep the Airflow and dashboard processes pointed at the same database URL. The
default is `sqlite:///./pipeline_metadata.db`; the local SQLite database is
appropriate for this single-machine prototype, not a multi-worker deployment.
The SQLAlchemy schema also supports MySQL. For a MySQL deployment, create the
database first, then set the same environment variable for Airflow and
Streamlit, without committing credentials:

```bash
export PIPELINE_METADATA_URL="mysql+pymysql://USER:PASSWORD@MYSQL_HOST:3306/PIPELINE_DB"
```

URL-encode special characters in credentials. The MySQL user needs permission
to create and update the metadata tables. If metadata storage is unavailable,
the DAG fails instead of silently running without recording its metadata.

In another Terminal window, activate the same Python environment and set the
same metadata URL before starting the dashboard:

```bash
cd /path/to/bigquery-data-pipeline
source .airflow-venv/bin/activate
export PIPELINE_METADATA_URL="sqlite:///$PWD/pipeline_metadata.db"
streamlit run dashboard.py
```

After starting Streamlit, open [http://localhost:8501](http://localhost:8501)
to view the dashboard. This address is local to your machine; the dashboard is
not publicly hosted. Catalog schema is synced from the BigQuery target table
after a successful CDC run. The generic
`load_to_bigquery.py` CLI does not currently write these CDC metadata records.

### Technology stack

```mermaid
flowchart LR
    subgraph Runtime["Application runtime"]
        python["Python 3.11"]
        airflow["Apache Airflow 2.10.5<br/>Hourly orchestration"]
        agent["cdc_agent.py<br/>Local one-file CDC command"]
        streamlit["Streamlit + pandas<br/>Local dashboard"]
    end
    subgraph Pipeline["Pipeline code"]
        validation["csv_validation.py<br/>orders_cdc.py + BigQuery SDK"]
        metadata["metadata_store.py<br/>SQLAlchemy + PyMySQL"]
    end
    subgraph Services["Data services"]
        bigquery["Google BigQuery<br/>Staging and target tables"]
        metadb["SQLite by default<br/>MySQL supported"]
    end
    auth["Google ADC"]

    airflow --> validation
    agent --> validation
    validation --> bigquery
    metadata --> metadb
    airflow --> metadata
    agent --> metadata
    streamlit --> metadata
    auth --> bigquery
    python -. runs .-> airflow
    python -. runs .-> streamlit
```

### System architecture

```mermaid
flowchart LR
    files["Incoming CSV files<br/>local/shared folder"]
    user["User provides filename<br/>and project.dataset.table"]
    agent["Local CDC agent<br/>cdc_agent.py"]
    scheduler["Airflow scheduler<br/>hourly UTC"]
    worker["Airflow task worker<br/>orders_cdc_hourly DAG"]
    validator["Structural and CDC validation"]
    stage["BigQuery staging table<br/>CSV load job"]
    merge["BigQuery MERGE<br/>newest time_updated per order_id"]
    target["BigQuery target table"]
    archive["Archive processed files"]
    store["Metadata store<br/>runs · validations · lineage · catalog"]
    catalog["Sync target schema and descriptions"]
    dashboard["Streamlit dashboard<br/>runs · quality · lineage · catalog"]

    user --> agent
    files --> agent --> validator
    scheduler --> worker
    files --> worker --> validator
    validator -- valid --> stage --> merge --> target
    merge --> archive
    validator -. pass/fail results .-> store
    worker -. run status .-> store
    agent -. run status .-> store
    merge -. lineage edges .-> store
    target --> catalog --> store
    store <--> dashboard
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

The generic CLI does not transform CSV values or persist lineage metadata; the
job ID and row count are reported when the load completes. The Airflow CDC DAG
persists its run, validation, lineage, and catalog metadata as described above.

Optionally pass `--location` when the dataset is in a specific BigQuery
location, such as `US` or `europe-west1`.

The load is an append operation. Re-running the command loads the rows again;
V1 does not deduplicate records or provide overwrite behavior.
