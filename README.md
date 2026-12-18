# Financial Reports Using Spark (Part 2)

## Status

Implemented in 3 steps:

1. **Step 1:** project base, config, source schema, ingestion/cleaning/enrichment modules, Docker skeleton, and documentation.
2. **Step 2:** four Structured Streaming report pipelines with watermarking, Toman conversion, and per-query checkpoints.
3. **Step 3:** MinIO service, S3A connector/config, bucket creation, and checkpointed CSV sinks to MinIO.

## Objective

Build a Python + Apache Spark **Structured Streaming** pipeline that reads transaction/CDR records from a monitored input directory, enriches them with a static paytype reference, calculates four analytical reports, and saves results as CSV files in MinIO (S3-compatible object storage).

## Project Structure

```text
.
├── data/
│   ├── input/                  # Streaming source directory (monitored by Spark)
│   │   └── REF_CBS_SMS2.csv     # Provided source file
│   └── reference/
│       └── Ref.xlsx            # Static paytype mapping
├── docker/
│   ├── Dockerfile              # Spark app image (+ S3A jars)
│   └── minio/
│       └── Dockerfile          # MinIO server built from the official binary
├── src/
│   ├── config.py               # Environment-based configuration
│   ├── main.py                 # Application entry point
│   ├── ingestion/
│   │   └── source.py           # Spark session, streaming source, reference loader
│   ├── transformations/
│   │   ├── cleaning.py         # Schema parsing, validation, DQ flags
│   │   └── enrichment.py       # Paytype reference join
│   ├── aggregations/
│   │   └── reports.py          # Report aggregations
│   └── storage/
│       ├── local.py            # Earlier local CSV sinks (kept for reference)
│       └── minio.py            # MinIO/S3A sink helpers
├── .env
├── .gitignore
├── docker-compose.yml
├── requirements.txt
└── README.md
```

## Input Data

### Source: `data/input/REF_CBS_SMS2.csv`

The source has 16 columns in this order: `ROAMSTATE_519`, `CUST_LOCAL_START_DATE_15`, `CDR_ID_1`, `CDR_SUB_ID_2`, `CDR_TYPE_3`, `SPLIT_CDR_REASON_4`, `RECORD_DATE`, `PAYTYPE_515`, `DEBIT_AMOUNT_42`, `SERVICEFLOW_498`, `EVENTSOURCE_CATE_17`, `USAGE_SERVICE_TYPE_19`, `SPECIALNUMBERINDICATOR_534`, `BE_ID_30`, `CALLEDPARTYIMSI_495`, `CALLINGPARTYIMSI_494`.

Fields used by the reports:

| Column | Type (declared) | Notes |
|---|---|---|
| `RECORD_DATE` | string in CSV, parsed to timestamp | Event-time column. Observed format: `yyyy/MM/dd HH:mm:ss`. |
| `PAYTYPE_515` | string/integer | Numeric pay type; joined to reference. |
| `DEBIT_AMOUNT_42` | decimal | Transaction amount (assignment states millirials). |
| `CDR_ID_1` | string | Record identifier, kept for debugging/DQ checks. |

Observed profile of the supplied file:

- 749,413 rows
- 2020-08-30 00:00:00 to 2020-08-30 00:59:59
- paytypes `0` and `1`

> The assignment text names the file `REF_CBS_SM2.csv`, but the supplied file is `REF_CBS_SMS2.csv`. The pipeline monitors the configured input directory and processes any CSV files placed there.

### Reference: `data/reference/Ref.xlsx`

| PayType | value |
|---:|---|
| 0 | Prepaid |
| 1 | Postpaid |

The reference is loaded from `Ref.xlsx` at startup (not hardcoded). Unknown `PAYTYPE_515` values are preserved as `Unknown (<value>)` rather than dropped.

## Streaming Design

- Source: **file-based Structured Streaming** (`spark.readStream.schema(...).csv(INPUT_DIR)`).
- Explicit 16-column schema; no streaming schema inference.
- `maxFilesPerTrigger` is configurable (default `1`).
- `RECORD_DATE` is parsed with an explicit format and used as the event-time column.
- Invalid/malformed records are flagged with `is_valid` and `dq_issues` and retained for inspection; report queries use valid rows only.
- Watermark is applied on `RECORD_DATE` with configurable `WATERMARK_DURATION` (default `10 minutes`) to bound aggregation state.
- All four queries use `outputMode("update")` and `foreachBatch`, with separate checkpoint directories under `CHECKPOINT_DIR`. Update mode emits results immediately for the bounded historical input.
- Empty follow-up batches are skipped so no empty report prefixes are created.

## Reports

1. **Daily revenue** (`daily_revenue`): total revenue per calendar day (`date`, `revenue`).
2. **Revenue per paytype, every 15 minutes** (`revenue_15min`): `RECORD_DATE` (window start), numeric `PayType`, `revenue`.
3. **Min/max revenue per paytype, every 15 minutes** (`min_max_revenue`): highest and lowest aggregated 15-minute revenue per paytype in the current micro-batch. Columns: `PayType`, `metric` (`maximum`/`minimum`), `RECORD_DATE`, `revenue`.
   - This interprets “peak revenue at a particular date/time” as the max/min **aggregated 15-minute revenue** per paytype, not the largest single transaction.
   - It is derived in `foreachBatch` from the finite 15-minute revenue micro-batch to avoid Spark's chained-stateful-aggregation global-watermark correctness check.
4. **Revenue and record count per paytype, every 15 minutes** (`revenue_count_15min`): `RECORD_DATE`, labeled `PayType` (`Prepaid`/`Postpaid`/`Unknown ...`), `Record_Count`, `revenue`.

All revenue values are exact decimals in **Toman** using `REVENUE_CONVERSION_FACTOR`.

## Revenue Unit Conversion

The assignment states `DEBIT_AMOUNT_42` is in **millirials** and reports must be in **Toman**.

Assumption used, made explicit and configurable:

- 1 Toman = 10 Rials
- 1 Rial = 1,000 millirials
- therefore **1 Toman = 10,000 millirials**

`revenue_toman = DEBIT_AMOUNT_42 / 10000`, controlled by `REVENUE_CONVERSION_FACTOR` in `.env`.

## Storage (MinIO)

- `docker-compose.yml` starts a local MinIO service and the Spark app.
- The Spark image includes `hadoop-aws` and the AWS SDK bundle so it can write to `s3a://...`.
- At startup the app configures Spark S3A settings from `.env` and creates the target bucket if it does not exist.
- Each report is written to `s3a://<MINIO_BUCKET>/<report_name>/batch-<id>/` as CSV (Spark writes a part file + `_SUCCESS`).
- Unique batch prefixes and checkpoints prevent duplicate writes after restart.
- MinIO console: `http://localhost:9001`. S3 API: `http://localhost:9000`. Default credentials are in `.env`.

## Configuration

See `.env` for defaults:

- `SPARK_MASTER`, `SPARK_APP_NAME`
- `INPUT_DIR`, `REFERENCE_FILE`, `CHECKPOINT_DIR`, `OUTPUT_DIR`
- `MINIO_ENDPOINT`, `MINIO_ACCESS_KEY`, `MINIO_SECRET_KEY`, `MINIO_BUCKET`, `MINIO_ROOT_USER`, `MINIO_ROOT_PASSWORD`, `MINIO_USE_SSL`
- `WATERMARK_DURATION`, `MAX_FILES_PER_TRIGGER`
- `REVENUE_CONVERSION_FACTOR`

## How to Run

Prerequisites: Docker + Docker Compose.

```bash
docker compose up --build
```

The Spark app waits for MinIO to become healthy, then starts all four streaming queries.

Stop with:

```bash
docker compose down
```

To clear all data, including report objects and checkpoints:

```bash
docker compose down -v
```

The `.env` file is supplied to containers by Docker Compose and is not copied into the image.

## Validation

Verified with the supplied file:

- 749,413 rows read
- 747,140 valid
- 2,273 flagged as `negative_debit_amount`
- daily revenue: `9,470,567.58` Toman
- 15-minute report: 8 rows
- min/max report: 4 rows
- revenue + count report: 8 rows

All four reports were written to MinIO under `financial-reports/<report_name>/batch-0000000000/`.

A controlled append of two test rows for `2020-08-31` produced `batch-0000000001` in every report:

- daily revenue: `2020-08-31,3.00`
- 15-minute revenue: paytype `0` → `1.00`, paytype `1` → `2.00`
- labeled revenue + count: `Prepaid,1,1.00`, `Postpaid,1,2.00`
- min/max: paytype `0` → `1.00`, paytype `1` → `2.00`

This confirms new input files are detected and written to MinIO correctly.

Inspect MinIO objects from the Spark container:

```bash
docker compose run --rm --no-deps spark-app python3 -c \
  "import boto3; from botocore.client import Config; c=boto3.client('s3', endpoint_url='http://minio:9000', aws_access_key_id='minioadmin', aws_secret_access_key='minioadmin', config=Config(signature_version='s3v4', s3={'addressing_style':'path'})); print([x['Key'] for x in c.list_objects_v2(Bucket='financial-reports')['Contents']])"
```

Or open the MinIO console at `http://localhost:9001`.
