# Data Warehouse ETL (MinIO + Airflow + ClickHouse)

Overview
- Ingests Google Play Store CSV into MinIO (data lake), cleans it with an Airflow DAG, and loads it into ClickHouse for analytics.
- Event-driven: uploading a file to the raw bucket triggers a webhook that starts the DAG automatically.

Architecture
![](img/arch.png)
- See `img/arch.png` for a high-level diagram of the components and data flow.

Components
- MinIO: object storage for raw and processed data (S3-compatible).
- Airflow: orchestrates the ETL steps; exposes REST API for programmatic triggers.
- ClickHouse: analytical columnar database, receives the cleaned dataset.
- Event Listener: small Flask app that receives MinIO webhook callbacks and triggers Airflow.

Project Structure
```
├── airflow/
│   ├── Dockerfile                          # Airflow image customization
│   ├── requirements.txt                    # Python deps (installed into Airflow image)
│   ├── dags/
│   │   ├── google_play_dw_dag.py           # Airflow DAG (event-driven ETL)
│   │   └── google_play_cleaning.py         # Pandas cleaning transformations
│   ├── logs/                               # Airflow runtime logs (generated)
│   └── plugins/                            # Airflow plugins (optional)
├── services/
│   └── event-listener/
│       ├── app.py                          # MinIO → Airflow webhook (Flask)
│       └── requirements.txt                # Flask + requests
├── data/
│   └── raw/
│       └── googleplaystore.csv             # Sample raw CSV
├── img/
│   └── arch.png                            # Architecture diagram (referenced in README)
├── docker-compose.yml                      # Orchestration of MinIO + Airflow + ClickHouse + webhook
├── .env.example                            # Environment variables used by compose
├── googleplaystore.csv                     # Original CSV copy (source of sample data)
└── README.md
```

How It Works
- Buckets:
  - Raw: `playstore-raw-data` (created on startup)
  - Processed: `playstore-processed-data` (separate; no events to avoid loops)
- Notifications: MinIO `notify_webhook:1` is configured to call the event listener; only the raw bucket registers `put` events with ARN `arn:minio:sqs::1:webhook`.
- Flow:
  - Upload any CSV to the raw bucket (e.g., key `raw/googleplaystore.csv`)
  - Event listener receives `s3:ObjectCreated:*` and triggers Airflow DAG `google_play_dw_pipeline`
  - DAG reads the uploaded object, cleans it (pandas transformations mirroring the notebook), writes `processed/<basename>_cleaned.csv` to the processed bucket, and loads into ClickHouse table `dw.googleplay_apps`

Setup
- Prerequisites: Docker and Docker Compose
- Configuration: `.env` contains credentials and names
  - `MINIO_BUCKET_RAW=playstore-raw-data`
  - `MINIO_BUCKET_PROCESSED=playstore-processed-data`
  - `AIRFLOW_API_USER=api`, `AIRFLOW_API_PASSWORD=api`

Run
- Start services: `docker compose up -d --build`
- URLs:
  - Airflow: http://localhost:8080 (user: `api`, pass: `api`)
  - MinIO Console: http://localhost:9001 (default `minioadmin/minioadmin`)
  - ClickHouse HTTP: http://localhost:8123

Trigger By Upload
- Using MinIO UI (Console):
  - Open http://localhost:9001, select bucket `playstore-raw-data`
  - Upload the CSV (e.g., as key `raw/googleplaystore.csv`)
- Or using `mc` CLI:
  - `mc alias set local http://localhost:9000 minioadmin minioadmin`
  - `mc cp data/raw/googleplaystore.csv local/playstore-raw-data/raw/googleplaystore.csv`

Verify In ClickHouse
- `docker exec -it clickhouse clickhouse-client`
- Example queries:
  - `SELECT count(*) FROM dw.googleplay_apps;`
  - `SELECT category, avg(rating) FROM dw.googleplay_apps GROUP BY category ORDER BY 2 DESC LIMIT 10;`

Logging & Debugging
- Event listener: `docker logs event-listener` (shows receipt, filtering, and Airflow trigger calls)
- Airflow tasks (INFO-level):
  - `clean_and_save_to_minio`: logs raw bucket/key, rows/cols read, rows/cols cleaned, processed bucket/key
  - `load_to_clickhouse`: logs processed bucket/key, rows/cols read, DB/table ensure, inserted row count
- MinIO setup: `docker logs minio-setup` (webhook config and bucket creation)

Troubleshooting
- Port conflict 9000: ClickHouse native port is not mapped on the host to avoid collision with MinIO’s 9000.
- Airflow API auth: credentials `api/api` created at startup; if changed, also update the event-listener env.
- Module import errors in Airflow: the custom Airflow image builds with Python deps from `airflow/requirements.txt`.
