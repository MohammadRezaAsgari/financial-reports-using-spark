# Financial Reports Using Spark

## Overview

Python + Apache Spark **Structured Streaming** pipeline that:

1. monitors a CSV input directory,
2. enriches records with a static paytype mapping from `Ref.xlsx`,
3. computes four revenue reports with event-time windows and a watermark,
4. writes the reports as CSV files to MinIO through Spark's S3A connector.

All revenue values are converted from millirials to Toman and written with exact decimal precision.

## Project Structure

```text
.
├── data/
│   ├── input/                  # Streaming source directory monitored by Spark
│   │   └── REF_CBS_SMS2.csv     # Source CSV file
│   └── reference/
│       └── Ref.xlsx            # Static paytype mapping
├── docker/
│   └── Dockerfile              # Spark image with PySpark and S3A jars
├── src/
│   ├── config.py               # Environment-based configuration
│   ├── main.py                 # Streaming application entry point
│   ├── ingestion/
│   │   └── source.py           # Spark session, file stream, reference loader
│   ├── transformations/
│   │   ├── cleaning.py         # Parsing, validation, DQ flags
│   │   └── enrichment.py       # Paytype reference join
│   ├── aggregations/
│   │   └── reports.py          # Four report aggregations
│   └── storage/
│       └── minio.py            # S3A configuration, bucket creation, CSV sinks
├── .env
├── .gitignore
├── docker-compose.yml
├── requirements.txt
└── README.md
```

## Input Data

### Source

`data/input/REF_CBS_SMS2.csv` has 16 columns in this order:

```text
ROAMSTATE_519, CUST_LOCAL_START_DATE_15, CDR_ID_1, CDR_SUB_ID_2,
CDR_TYPE_3, SPLIT_CDR_REASON_4, RECORD_DATE, PAYTYPE_515,
DEBIT_AMOUNT_42, SERVICEFLOW_498, EVENTSOURCE_CATE_17,
USAGE_SERVICE_TYPE_19, SPECIALNUMBERINDICATOR_534, BE_ID_30,
CALLEDPARTYIMSI_495, CALLINGPARTYIMSI_494
```

The pipeline declares this full schema explicitly so Spark CSV mapping stays aligned by position.

Fields used by the reports:

| Column | Type | Notes |
|---|---|---|
| `RECORD_DATE` | string parsed to timestamp | Event-time column. Format: `yyyy/MM/dd HH:mm:ss`. |
| `PAYTYPE_515` | string / integer | Numeric paytype joined to the reference. |
| `DEBIT_AMOUNT_42` | decimal | Transaction amount in millirials. |
| `CDR_ID_1` | string | Record identifier kept for debugging. |

Observed profile of the supplied file:

- 749,413 rows
- 2020-08-30 00:00:00 to 2020-08-30 00:59:59
- paytypes `0` and `1`

The pipeline monitors `INPUT_DIR`, so any new CSV file placed there is processed. Editing an existing file in place does not trigger reprocessing.

### Paytype Reference

`data/reference/Ref.xlsx`:

| PayType | value |
|---:|---|
| 0 | Prepaid |
| 1 | Postpaid |

The mapping is loaded from the file, not hardcoded. Unknown paytypes are preserved as `Unknown (<value>)` instead of being dropped.

## Streaming Design

- Source: `spark.readStream.schema(...).csv(INPUT_DIR)`.
- `MAX_FILES_PER_TRIGGER` limits how many new files are read per micro-batch.
- `RECORD_DATE` is parsed explicitly and used as the event-time column.
- A watermark on `RECORD_DATE` bounds aggregation state. It does not delay output and does not reread old files.
- Invalid or malformed records are flagged with `is_valid` and `dq_issues`; report queries use valid rows only.
- All four queries use `outputMode("update")` with `foreachBatch` and separate checkpoint directories.
- `update` mode emits only aggregate rows changed by the current micro-batch. This avoids the long wait required by `append` mode for window finalization.
- Only new files are read. Spark uses stored aggregation state to update affected windows.
- Empty follow-up batches are skipped so no empty report prefixes are created.

## Reports

1. **Daily revenue** (`daily_revenue`): `date`, `revenue`.
2. **Revenue per paytype every 15 minutes** (`revenue_15min`): window start, numeric `PayType`, `revenue`.
3. **Min/max revenue per paytype every 15 minutes** (`min_max_revenue`): `PayType`, `metric` (`maximum`/`minimum`), window start, `revenue`.
   - This is the highest and lowest aggregated 15-minute revenue per paytype in the current micro-batch.
   - It is derived from the finite micro-batch inside `foreachBatch` to keep the pipeline simple.
4. **Revenue and record count per paytype every 15 minutes** (`revenue_count_15min`): window start, labeled `PayType`, `Record_Count`, `revenue`.

## Revenue Conversion

Source amounts are in **millirials**; reports are in **Toman**.

```text
1 Toman = 10 Rials
1 Rial   = 1,000 millirials
1 Toman  = 10,000 millirials

revenue_toman = DEBIT_AMOUNT_42 / REVENUE_CONVERSION_FACTOR
```

`REVENUE_CONVERSION_FACTOR` defaults to `10000` and is configurable in `.env`.

## Storage

`docker-compose.yml` starts two services:

- `minio`: `docker.arvancloud.ir/coollabsio/minio:latest`
- `spark-app`: the Python/Spark application built from `docker/Dockerfile`

The Spark image includes `hadoop-aws` and the AWS SDK bundle for S3A. At startup the app:

1. configures S3A from `.env`,
2. creates `MINIO_BUCKET` if it does not exist,
3. writes each report batch to:

```text
s3a://<MINIO_BUCKET>/<report_name>/batch-<id>/
```

Each batch contains a Spark part CSV and `_SUCCESS`. Unique batch prefixes and checkpoints prevent duplicate writes after restart. If a later batch updates an existing window, the newer batch contains the updated value.

MinIO endpoints:

- S3 API: `http://localhost:9000`
- Console: `http://localhost:9001`

Default credentials are in `.env`.

## Configuration

Environment variables in `.env`:

```text
SPARK_MASTER
SPARK_APP_NAME
INPUT_DIR
REFERENCE_FILE
CHECKPOINT_DIR
MINIO_ENDPOINT
MINIO_ACCESS_KEY
MINIO_SECRET_KEY
MINIO_BUCKET
MINIO_ROOT_USER
MINIO_ROOT_PASSWORD
MINIO_USE_SSL
WATERMARK_DURATION
MAX_FILES_PER_TRIGGER
REVENUE_CONVERSION_FACTOR
```

## Running

Prerequisites: Docker and Docker Compose.

Start the services:

```bash
docker compose up --build
```

Stop without deleting data:

```bash
docker compose down
```

Stop and delete all report objects and checkpoints:

```bash
docker compose down -v
```

## Validation

With the supplied source file:

- 749,413 rows read
- 747,140 valid
- 2,273 flagged as `negative_debit_amount`
- daily revenue: `9,470,567.58` Toman
- `revenue_15min`: 8 rows
- `min_max_revenue`: 4 rows
- `revenue_count_15min`: 8 rows

All four reports were written to MinIO under `financial-reports/<report_name>/batch-0000000000/`.

A controlled append test with two rows dated `2020-08-31` produced `batch-0000000001` in every report, confirming that new files are detected and saved correctly.

Inspect MinIO objects from the Spark container:

```bash
docker compose run --rm --no-deps spark-app python3 -c \
  "import boto3; from botocore.client import Config; c=boto3.client('s3', endpoint_url='http://minio:9000', aws_access_key_id='minioadmin', aws_secret_access_key='minioadmin', config=Config(signature_version='s3v4', s3={'addressing_style':'path'})); print([x['Key'] for x in c.list_objects_v2(Bucket='financial-reports')['Contents']])"
```
