"""
MinIO Webhook Listener → Airflow Trigger

This tiny Flask service receives MinIO (S3-compatible) event callbacks and
triggers an Airflow DAG run with the uploaded object's bucket + key as conf.

Environment:
- AIRFLOW_API_URL: Airflow REST base (default http://airflow:8080/api/v1)
- AIRFLOW_API_USER / AIRFLOW_API_PASSWORD: basic auth credentials
- TARGET_DAG_ID: DAG to trigger (default google_play_dw_pipeline)
- BUCKET_FILTER: optional bucket name to accept (ignore others)
"""

import os
import json
import logging
from urllib.parse import unquote_plus

import requests
from flask import Flask, request, jsonify


logging.basicConfig(level=logging.INFO)
log = logging.getLogger("event-listener")

AIRFLOW_API_URL = os.environ.get("AIRFLOW_API_URL", "http://airflow:8080/api/v1").rstrip("/")
AIRFLOW_USER = os.environ.get("AIRFLOW_API_USER", "api")
AIRFLOW_PASS = os.environ.get("AIRFLOW_API_PASSWORD", "api")
TARGET_DAG_ID = os.environ.get("TARGET_DAG_ID", "google_play_dw_pipeline")
BUCKET_FILTER = os.environ.get("BUCKET_FILTER")  # optional

app = Flask(__name__)


@app.get("/healthz")
def healthz():
    return {"ok": True}


def _trigger_airflow(bucket: str, key: str):
    """POST a DAG run to Airflow carrying bucket/key in conf."""
    url = f"{AIRFLOW_API_URL}/dags/{TARGET_DAG_ID}/dagRuns"
    payload = {"conf": {"bucket": bucket, "key": key}}
    log.info("Trigger DAG %s for %s/%s", TARGET_DAG_ID, bucket, key)
    resp = requests.post(url, auth=(AIRFLOW_USER, AIRFLOW_PASS), json=payload, timeout=10)
    if resp.status_code >= 300:
        raise RuntimeError(f"Airflow API error {resp.status_code}: {resp.text}")
    return resp.json()


@app.post("/minio")
def minio_events():
    log.info("Received MinIO event callback")
    try:
        event = request.get_json(force=True, silent=False)
    except Exception as e:
        log.exception("Invalid JSON: %s", e)
        return jsonify({"error": "invalid json"}), 400

    # MinIO sends a Records list following S3 event schema
    records = event.get("Records", [])
    triggered = []
    for rec in records:
        event_name = rec.get("eventName", "")
        if not event_name.startswith("s3:ObjectCreated:"):
            log.info("Skip non-create event: %s", event_name)
            continue
        bucket = rec.get("s3", {}).get("bucket", {}).get("name")
        key = rec.get("s3", {}).get("object", {}).get("key")
        if not bucket or not key:
            log.info("Missing bucket/key in record: %s", rec)
            continue
        key = unquote_plus(key)
        if BUCKET_FILTER and BUCKET_FILTER != bucket:
            log.info("Skip bucket: %s (filter=%s)", bucket, BUCKET_FILTER)
            continue
        try:
            log.info("Triggering Airflow for bucket=%s key=%s", bucket, key)
            out = _trigger_airflow(bucket, key)
            triggered.append({"bucket": bucket, "key": key, "run": out})
        except Exception as e:
            log.exception("Failed to trigger Airflow for %s/%s: %s", bucket, key, e)
            return jsonify({"error": str(e)}), 500

    log.info("Triggered %d DAG run(s)", len(triggered))
    return jsonify({"triggered": triggered}), 200


if __name__ == "__main__":
    app.run(host="0.0.0.0", port=5000)
