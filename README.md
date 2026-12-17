# Financial Reports Using Spark (Part 2)

## Status

This repository is being implemented in 3 steps as requested:

1. **Step 1: project base requirements** — project structure, config, schemas, ingestion/cleaning/enrichment modules, Docker base, and documentation skeleton.
2. **Step 2 (this commit/state): complete the four Structured Streaming report pipelines** — watermarked window aggregations, conversion to Toman, local batch sinks, and per-query checkpoints.
3. **Step 3:** add MinIO integration and report saving/checkpointed sinks.

## Objective

Build a Python + Apache Spark **Structured Streaming** pipeline that reads transaction/CDR records from a monitored input directory, enriches them with a static paytype reference, calculates four analytical reports, and saves results as CSV files in MinIO (S3-compatible object storage).

## Project Structure

```text
.
├── data/
│   ├── input/                  # Streaming source directory (monitored by Spark)
│   │   └── REF_CBS_SMS2.csv     # Provided source file (note: filename in repo)
│   └── reference/
│       └── Ref.xlsx            # Static paytype mapping
├── docker/
│   └── Dockerfile
├── src/
│   ├── config.py               # Environment-based configuration
│   ├── main.py                 # Application entry point
│   ├── ingestion/
│   │   └── source.py           # Spark session, streaming source, reference loader
│   ├── transformations/
│   │   ├── cleaning.py         # Schema parsing, validation, DQ flags
│   │   └── enrichment.py       # Paytype reference join
│   ├── aggregations/
│   │   └── reports.py          # Report aggregations (step 2)
│   └── storage/
│       ├── local.py            # Temporary local CSV sinks (step 2)
│       └── minio.py            # MinIO/S3A sink helpers (step 3)
├── tests/
├── .env
├── .gitignore
├── docker-compose.yml
├── requirements.txt
└── README.md
```

## Input Data (inspected)

### Source: `data/input/REF_CBS_SMS2.csv`

Observed columns:

- `ROAMSTATE_519`, `CUST_LOCAL_START_DATE_15`, `CDR_ID_1`, `CDR_SUB_ID_2`, `CDR_TYPE_3`, `SPLIT_CDR_REASON_4`, `RECORD_DATE`, `PAYTYPE_515`, `DEBIT_AMOUNT_42`, `SERVICEFLOW_498`, `EVENTSOURCE_CATE_17`, `USAGE_SERVICE_TYPE_19`, `SPECIALNUMBERINDICATOR_534`, `BE_ID_30`, `CALLEDPARTYIMSI_495`, `CALLINGPARTYIMSI_494`

Fields used by the reports:

| Column | Type (declared) | Notes |
|---|---|---|
| `RECORD_DATE` | string in CSV, parsed to timestamp | Event-time column. Observed format: `yyyy/MM/dd HH:mm:ss` (e.g. `2020/08/30 00:42:56`). |
| `PAYTYPE_515` | string/integer | Numeric pay type; joined to reference. Observed values: `0`, `1`. |
| `DEBIT_AMOUNT_42` | decimal | Transaction amount (assignment states millirials). |
| `CDR_ID_1` | string | Record identifier, kept for debugging/DQ checks. |

Observed data profile (from the provided file):
- 749,413 rows
- date range: 2020-08-30 00:00:00 to 2020-08-30 00:59:59 (single-day dataset)
- paytypes: `0` = 543,756 rows, `1` = 205,657 rows
- no null/empty values detected in key columns; no malformed dates/amounts detected in quick scan

> Note: the assignment text names the file `REF_CBS_SM2.csv`, but the supplied file in this workspace is `REF_CBS_SMS2.csv`. The pipeline uses the configured input directory and will process CSV files placed there.

### Reference: `data/reference/Ref.xlsx`

| PayType | value |
|---:|---|
| 0 | Prepaid |
| 1 | Postpaid |

The reference is loaded from `Ref.xlsx` as a static dataset at startup (not hardcoded in transformations). Unknown `PAYTYPE_515` values are preserved as `Unknown (<value>)` rather than dropped.

## Streaming Design


- Source: **file-based Structured Streaming** using `spark.readStream.schema(...).csv(INPUT_DIR)`.
- Schema is explicit (no streaming schema inference). All source columns are declared in their original order so Spark maps fields by position; downstream logic only uses the report fields.
- `maxFilesPerTrigger` is configurable (default `1`).
- `RECORD_DATE` is parsed with an explicit format.
- Invalid/malformed records are flagged with `is_valid` and `dq_issues` and retained for inspection (not silently dropped).
- Reference mapping is a static DataFrame joined to the streaming transactions.
- Only original raw values needed for validation/debug are kept (`raw_RECORD_DATE`, `raw_PAYTYPE_515`, `raw_DEBIT_AMOUNT_42`).
- Watermarking is applied on `RECORD_DATE` with configurable `WATERMARK_DURATION` (default `10 minutes`) to bound state for windowed aggregations.
- All report queries use `outputMode("update")` and `foreachBatch`, with separate checkpoint directories under `CHECKPOINT_DIR`. Update mode is used so historical one-day input still emits results immediately; append mode would wait for the watermark to pass the window end before finalizing a window.

## Reports (Step 2)

1. **Daily revenue** (`daily_revenue`): total revenue per calendar day (`date`, `revenue`).
2. **Revenue per paytype, every 15 minutes** (`revenue_15min`): `RECORD_DATE` (window start), numeric `PayType`, `revenue`.
3. **Min/max revenue per paytype, every 15 minutes** (`min_max_revenue`): for each numeric `PayType`, the 15-minute interval with highest and lowest aggregated revenue in the current micro-batch. Output has `PayType`, `metric` (`maximum`/`minimum`), `RECORD_DATE`, `revenue`.
   - **Ambiguity:** the assignment also mentions “peak revenue at a particular date/time.” This implementation interprets max/min as the max/min **aggregated 15-minute revenue** per paytype, not the largest transaction. Logic is isolated in `min_max_from_15min_revenue` if a different interpretation is needed.
   - The second aggregation is applied inside `foreachBatch` to a finite batch DataFrame; a second stateful streaming aggregation would trigger Spark's global-watermark correctness check.
4. **Revenue and record count per paytype, every 15 minutes** (`revenue_count_15min`): `RECORD_DATE`, labeled `PayType` (`Prepaid`/`Postpaid`, unknown preserved), `Record_Count`, `revenue`.

All revenue values are exact decimals in **Toman** using `REVENUE_CONVERSION_FACTOR`.

### Step 2 output strategy

Until Step 3 wires MinIO, each report is written to local CSV part directories under `OUTPUT_DIR/<report_name>/batch-<id>/`. Each micro-batch writes to a unique directory (no overwrite of previous results), and checkpoints prevent replayed batches from being written twice after a restart. `min_max_revenue` derives its rows from the same 15-minute revenue micro-batch immediately before writing. Empty follow-up batches are skipped so they do not create empty report folders.

Verified with the supplied file: 749,413 rows read, 747,140 valid, 2,273 flagged as `negative_debit_amount`; the four report folders each contain one non-empty `batch-0000000000` CSV, with total 15-minute revenue matching the daily report (rounding at group level may differ by 0.01 Toman).

## Revenue Unit Conversion

The assignment states `DEBIT_AMOUNT_42` is in **millirials** and reports must be in **Toman**.

Assumption used (made explicit/configurable):
- 1 Toman = 10 Rials
- 1 Rial = 1,000 millirials
- therefore **1 Toman = 10,000 millirials**

So: `revenue_toman = DEBIT_AMOUNT_42 / 10000`.

This is controlled by `REVENUE_CONVERSION_FACTOR` (default `10000`) in `.env` / config so it can be changed if the data owner clarifies a different unit.

## Configuration

See `.env` for defaults/placeholders:

- `SPARK_MASTER`, `SPARK_APP_NAME`
- `INPUT_DIR`, `REFERENCE_FILE`, `CHECKPOINT_DIR`, `OUTPUT_DIR`
- `MINIO_ENDPOINT`, `MINIO_ACCESS_KEY`, `MINIO_SECRET_KEY`, `MINIO_BUCKET`, `MINIO_ROOT_USER`, `MINIO_ROOT_PASSWORD`, `MINIO_USE_SSL`
- `WATERMARK_DURATION`, `MAX_FILES_PER_TRIGGER`
- `REVENUE_CONVERSION_FACTOR`

## How to Run (Step 2)

### Prerequisites
- Docker + Docker Compose

### Start
```bash
docker compose up --build
```

This starts the Spark Structured Streaming queries and writes local CSV report batches under `output/<report_name>/batch-<id>/`. Checkpoints are persisted in the Docker `checkpoints` volume.

The `.env` file is supplied to the container by Docker Compose (`env_file`) and is not copied into the image.

> Docker image is pulled from `docker.arvancloud.ir` (configured in `docker/Dockerfile`). The Spark base image already includes PySpark.

### Inspect local Step 2 output
```bash
Get-ChildItem -Recurse output
Get-Content output\daily_revenue\batch-0000000000\*.csv
```

### Stop
```bash
docker compose down
```

### Local (optional, if you have Spark/Java configured)
```bash
pip install -r requirements.txt
python -m src.main
```

## Next Steps

- **Step 3:** add MinIO service/config, S3A connector jars, bucket creation, CSV sinks with checkpoints, and end-to-end validation.
