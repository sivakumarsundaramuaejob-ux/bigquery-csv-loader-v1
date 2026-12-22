# BigQuery CSV Loader (V1)

A small command-line pipeline that loads a local CSV file into a Google BigQuery
table. It uses Application Default Credentials (ADC), autodetects the table
schema, and appends rows. BigQuery creates the destination table if it does not
already exist.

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

All detected issues are printed to stderr, and the load stops without sending
the file to BigQuery. Blank individual field values are allowed; this
schema-agnostic validation does not enforce data types or business rules.

### Validation flow

```mermaid
flowchart TD
    source["Local CSV file"]
    exists{"Does the file exist?"}
    validator["validate_csv_file()"]
    checks["Check CSV syntax and UTF-8<br/>Check header and column names<br/>Check row widths and blank rows<br/>Require at least one data row"]
    issues{"Any validation issues?"}
    reject["Report error to stderr<br/>Exit 1; do not contact BigQuery"]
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
