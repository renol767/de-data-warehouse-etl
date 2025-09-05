from __future__ import annotations

"""
Google Play Store ETL DAG

This DAG is triggered by MinIO object-created events (via the event-listener
service). It performs two steps:
  1) Read a raw CSV from MinIO, apply cleaning logic, and write a processed CSV
     to a dedicated processed bucket.
  2) Load the processed CSV into ClickHouse (database: dw, table: googleplay_apps).

Key environment variables are sourced from docker-compose and .env.
"""

import io
import os
import logging
from datetime import datetime
from pathlib import Path

import pandas as pd
from airflow import DAG
from airflow.operators.python import PythonOperator
from minio import Minio
from clickhouse_driver import Client as ChClient

from google_play_cleaning import clean_googleplay_df


# Environment configuration
MINIO_ENDPOINT = os.environ.get("MINIO_ENDPOINT", "minio:9000")
MINIO_ACCESS_KEY = os.environ.get("MINIO_ROOT_USER", "minioadmin")
MINIO_SECRET_KEY = os.environ.get("MINIO_ROOT_PASSWORD", "minioadmin")
MINIO_SECURE = os.environ.get("MINIO_SECURE", "false").lower() == "true"
MINIO_BUCKET_RAW = os.environ.get("MINIO_BUCKET_RAW", "playstore-raw-data")
MINIO_BUCKET_PROCESSED = os.environ.get("MINIO_BUCKET_PROCESSED", "playstore-raw-data")

CLICKHOUSE_HOST = os.environ.get("CLICKHOUSE_HOST", "clickhouse")
CLICKHOUSE_PORT = int(os.environ.get("CLICKHOUSE_NATIVE_PORT", "9000"))
CLICKHOUSE_DB = os.environ.get("CLICKHOUSE_DB", "dw")
CLICKHOUSE_USER = os.environ.get("CLICKHOUSE_USER", "default")
CLICKHOUSE_PASSWORD = os.environ.get("CLICKHOUSE_PASSWORD", "")

DEFAULT_RAW_OBJECT = "raw/googleplaystore.csv"  # fallback key when none specified
log = logging.getLogger("google_play_dw")


def get_minio_client() -> Minio:
    """Create a MinIO client using env configuration."""
    return Minio(
        MINIO_ENDPOINT,
        access_key=MINIO_ACCESS_KEY,
        secret_key=MINIO_SECRET_KEY,
        secure=MINIO_SECURE,
    )


def ensure_bucket(client: Minio, bucket: str) -> None:
    """Create a bucket when it doesn't exist (idempotent)."""
    if not client.bucket_exists(bucket):
        client.make_bucket(bucket)


def task_clean_and_save_to_minio(**kwargs):
    log.info("Task start: clean_and_save_to_minio")
    client = get_minio_client()
    # Resolve object from DAG run conf (triggered by MinIO event)
    conf = (kwargs.get("dag_run").conf or {}) if kwargs.get("dag_run") else {}
    raw_bucket = conf.get("bucket", MINIO_BUCKET_RAW)
    raw_object = conf.get("key", DEFAULT_RAW_OBJECT)
    log.info("Using raw object: bucket=%s key=%s", raw_bucket, raw_object)

    # Read raw CSV from MinIO
    resp = client.get_object(raw_bucket, raw_object)
    try:
        data = resp.read()
    finally:
        resp.close()
        resp.release_conn()
    df_raw = pd.read_csv(io.BytesIO(data))
    log.info("Read raw CSV: rows=%s, cols=%s", df_raw.shape[0], df_raw.shape[1])

    # Clean
    df_clean = clean_googleplay_df(df_raw)
    log.info("Cleaned DataFrame: rows=%s, cols=%s", df_clean.shape[0], df_clean.shape[1])

    # Save cleaned CSV back to MinIO under processed/
    base = Path(raw_object).name
    processed_object = f"processed/{base.replace('.csv', '')}_cleaned.csv"
    ensure_bucket(client, MINIO_BUCKET_PROCESSED)
    buf = io.BytesIO()
    df_clean.to_csv(buf, index=False)
    buf.seek(0)
    client.put_object(
        MINIO_BUCKET_PROCESSED,
        processed_object,
        buf,
        length=len(buf.getvalue()),
        content_type="text/csv",
    )
    log.info("Wrote processed CSV to: bucket=%s key=%s", MINIO_BUCKET_PROCESSED, processed_object)

    # Push XCom for next task
    ti = kwargs["ti"]
    ti.xcom_push(key="processed_bucket", value=MINIO_BUCKET_PROCESSED)
    ti.xcom_push(key="processed_object", value=processed_object)
    log.info("Task end: clean_and_save_to_minio (xcom set)")


def task_load_to_clickhouse(**kwargs):
    log.info("Task start: load_to_clickhouse")
    # Fetch cleaned data from MinIO using XCom
    ti = kwargs["ti"]
    bucket = ti.xcom_pull(key="processed_bucket", task_ids="clean_and_save_to_minio")
    key = ti.xcom_pull(key="processed_object", task_ids="clean_and_save_to_minio")
    log.info("Loading processed object: bucket=%s key=%s", bucket, key)

    mclient = get_minio_client()
    resp = mclient.get_object(bucket, key)
    try:
        data = resp.read()
    finally:
        resp.close()
        resp.release_conn()
    df = pd.read_csv(io.BytesIO(data))
    log.info("Read processed CSV: rows=%s, cols=%s", df.shape[0], df.shape[1])

    # Normalize dtypes for ClickHouse (dates, integers, floats)
    if "Last_Updated" in df.columns:
        df["Last_Updated"] = pd.to_datetime(df["Last_Updated"], errors="coerce").dt.date
    for col in ["Reviews", "Installs", "Last_Updated_Days"]:
        if col in df.columns:
            df[col] = pd.to_numeric(df[col], errors="coerce").astype("Int64")
    for col in ["Rating", "Price", "Size"]:
        if col in df.columns:
            df[col] = pd.to_numeric(df[col], errors="coerce").astype("float64")

    # Prepare ClickHouse
    log.info("Connecting ClickHouse host=%s port=%s user=%s", CLICKHOUSE_HOST, CLICKHOUSE_PORT, CLICKHOUSE_USER)
    ch = ChClient(host=CLICKHOUSE_HOST, port=CLICKHOUSE_PORT, user=CLICKHOUSE_USER, password=CLICKHOUSE_PASSWORD)
    ch.execute(f"CREATE DATABASE IF NOT EXISTS {CLICKHOUSE_DB}")
    log.info("Ensured database: %s", CLICKHOUSE_DB)

    create_sql = f"""
    CREATE TABLE IF NOT EXISTS {CLICKHOUSE_DB}.googleplay_apps (
        app String,
        category String,
        rating Nullable(Float32),
        reviews Nullable(Int64),
        size Nullable(Float64),
        installs Nullable(Int64),
        type Nullable(String),
        price Nullable(Float64),
        content_rating Nullable(String),
        genres Nullable(String),
        pri_genres Nullable(String),
        sec_genres Nullable(String),
        last_updated Date,
        last_updated_days Nullable(Int32),
        current_ver Nullable(String),
        current_ver_updated Nullable(String),
        android_ver Nullable(String),
        version_begin Nullable(String),
        version_end Nullable(String),
        ingested_at DateTime DEFAULT now()
    ) ENGINE = MergeTree()
    ORDER BY (category, app)
    """
    ch.execute(create_sql)
    log.info("Ensured table: %s.googleplay_apps", CLICKHOUSE_DB)

    # Map columns from DataFrame to table, filling missing columns with None
    def get(col: str):
        return df[col] if col in df.columns else pd.Series([None] * len(df))

    records = list(
        zip(
            get("App").fillna(""),
            get("Category").fillna(""),
            get("Rating").where(pd.notnull(get("Rating")), None),
            get("Reviews").where(pd.notnull(get("Reviews")), None),
            get("Size").where(pd.notnull(get("Size")), None),
            get("Installs").where(pd.notnull(get("Installs")), None),
            get("Type").where(pd.notnull(get("Type")), None),
            get("Price").where(pd.notnull(get("Price")), None),
            get("Content_Rating").where(pd.notnull(get("Content_Rating")), None),
            get("Genres").where(pd.notnull(get("Genres")), None),
            get("Pri_Genres").where(pd.notnull(get("Pri_Genres")), None),
            get("Sec_Genres").where(pd.notnull(get("Sec_Genres")), None),
            get("Last_Updated"),
            get("Last_Updated_Days").where(pd.notnull(get("Last_Updated_Days")), None),
            get("Current_Ver").where(pd.notnull(get("Current_Ver")), None),
            get("Current_Ver_updated").where(pd.notnull(get("Current_Ver_updated")), None),
            get("Android_Ver").where(pd.notnull(get("Android_Ver")), None),
            get("Version_begin").where(pd.notnull(get("Version_begin")), None),
            get("Version_end").where(pd.notnull(get("Version_end")), None),
        )
    )

    insert_sql = f"""
    INSERT INTO {CLICKHOUSE_DB}.googleplay_apps (
        app, category, rating, reviews, size, installs, type, price,
        content_rating, genres, pri_genres, sec_genres,
        last_updated, last_updated_days,
        current_ver, current_ver_updated, android_ver, version_begin, version_end
    ) VALUES
    """
    ch.execute(insert_sql, records)
    log.info("Inserted rows: %s", len(records))
    log.info("Task end: load_to_clickhouse")


default_args = {"owner": "airflow", "depends_on_past": False, "retries": 0}

with DAG(
    dag_id="google_play_dw_pipeline",
    default_args=default_args,
    description="MinIO event-driven: raw -> clean -> ClickHouse",
    schedule_interval=None,
    start_date=datetime(2024, 1, 1),
    catchup=False,
) as dag:
    clean_and_stage = PythonOperator(task_id="clean_and_save_to_minio", python_callable=task_clean_and_save_to_minio)
    load_ch = PythonOperator(task_id="load_to_clickhouse", python_callable=task_load_to_clickhouse)
    clean_and_stage >> load_ch
