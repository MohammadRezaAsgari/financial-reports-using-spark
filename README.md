# Financial Reports Using Spark (Part 2)

## Status

This repository is being implemented in 3 steps as requested:

1. **Step 1 (this commit/state): project base requirements** — project structure, config, schemas, ingestion/cleaning/enrichment modules, Docker base, and documentation skeleton.
2. **Step 2:** complete the four Structured Streaming report pipelines.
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

## Streaming Design (base)

- Source: **file-based Structured Streaming** using `spark.readStream.schema(...).csv(INPUT_DIR)`.
- Schema is explicit (no streaming schema inference).
- `maxFilesPerTrigger` is configurable (default `1`).
- `RECORD_DATE` is parsed with an explicit format.
- Invalid/malformed records are flagged with `is_valid` and `dq_issues` and retained for inspection (not silently dropped).
- Reference mapping is a static DataFrame joined to the streaming transactions.
- Only original raw values needed for validation/debug are kept (`raw_RECORD_DATE`, `raw_PAYTYPE_515`, `raw_DEBIT_AMOUNT_42`).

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

## How to Run (Step 1 base)

### Prerequisites
- Docker + Docker Compose

### Start
```bash
docker compose up --build
```

This currently builds the Spark app container and initializes the base pipeline components (config, Spark session, schema/reference loading). The report streaming queries and MinIO sinks are added in steps 2 and 3.

The `.env` file is supplied to the container by Docker Compose (`env_file`) and is not copied into the image.

> Docker images are pulled via the `docker.arvancloud.ir` registry (configured in `docker/Dockerfile`; MinIO will use the same registry in step 3).

### Local (optional, if you have Spark/Java configured)
```bash
pip install -r requirements.txt
python -m src.main
```

## Next Steps

- **Step 2:** implement the 4 report aggregations (daily revenue, 15-min revenue by paytype, min/max 15-min interval per paytype, 15-min revenue+count with paytype labels), watermarking, and streaming query wiring.
- **Step 3:** add MinIO service/config, S3A connector deps, bucket creation, CSV sinks with checkpoints, and end-to-end validation.
