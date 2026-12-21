import json
import os
import sys
import urllib.request
import uuid

import psycopg
from anthropic import Anthropic
from dotenv import load_dotenv
from pydantic import BaseModel

load_dotenv()
MODEL_ID = "claude-sonnet-5"
DEFAULT_SOURCE_API_URL = "http://127.0.0.1:8000/source/claims"
ALLOWED_CLAIM_TYPES = {"auto", "property", "travel", "liability", "other"}
ALLOWED_URGENCY_LEVELS = {"low", "medium", "high"}

SCHEMA_STATEMENTS = (
    """CREATE TABLE IF NOT EXISTS raw_claims (id BIGSERIAL PRIMARY KEY, external_id TEXT NOT NULL, sender_email TEXT NOT NULL, received_at_raw TEXT NOT NULL, subject TEXT NOT NULL, body TEXT NOT NULL, run_id TEXT NOT NULL, ingested_at TIMESTAMPTZ NOT NULL DEFAULT NOW());""",
    """CREATE TABLE IF NOT EXISTS processed_claims (external_id TEXT PRIMARY KEY, sender_email TEXT NOT NULL, subject TEXT NOT NULL, received_at_raw TEXT NOT NULL, source_copy_count INTEGER NOT NULL, data_quality_issues TEXT NOT NULL, policy_number TEXT NOT NULL, incident_date TEXT NOT NULL, claim_type TEXT NOT NULL, urgency TEXT NOT NULL, summary TEXT NOT NULL, missing_information TEXT NOT NULL, needs_human_review BOOLEAN NOT NULL, processed_at TIMESTAMPTZ NOT NULL DEFAULT NOW(), run_id TEXT NOT NULL);""",
    """CREATE TABLE IF NOT EXISTS pipeline_runs (run_id TEXT PRIMARY KEY, completed_at TIMESTAMPTZ NOT NULL DEFAULT NOW(), source_count INTEGER NOT NULL, clean_count INTEGER NOT NULL, review_count INTEGER NOT NULL, status TEXT NOT NULL);""",
)

CLEAN_QUERY = """
WITH ranked AS (
    SELECT external_id, sender_email, subject, body, received_at_raw,
           COUNT(*) OVER (PARTITION BY external_id) AS source_copy_count,
           ROW_NUMBER() OVER (PARTITION BY external_id ORDER BY id DESC) AS duplicate_rank
    FROM raw_claims
)
SELECT external_id, sender_email, subject, body, received_at_raw, source_copy_count
FROM ranked WHERE duplicate_rank = 1 ORDER BY external_id;
"""

def require_environment_variable(name):
    value = os.getenv(name)
    if not value:
        raise RuntimeError(f"Missing required environment variable: {name}")
    return value

def fetch_source_claims(source_url):
    with urllib.request.urlopen(source_url, timeout=120) as response:
        payload = json.load(response)
    return payload["claims"]

def stage_and_clean_claims(database_url, source_claims, run_id):
    with psycopg.connect(database_url) as conn:
        with conn.cursor() as cur:
            for statement in SCHEMA_STATEMENTS:
                cur.execute(statement)
            cur.execute("DELETE FROM raw_claims;")
            cur.executemany("""INSERT INTO raw_claims (external_id, sender_email, received_at_raw, subject, body, run_id) VALUES (%s, %s, %s, %s, %s, %s);""", [(claim["external_id"], claim["sender_email"], claim["received_at"], claim["subject"], claim["body"], run_id) for claim in source_claims])
            cur.execute(CLEAN_QUERY)
            rows = cur.fetchall()
    clean_claims = []
    for row in rows:
        normalized_email = row[1].strip().lower()
        issues = []
        if row[5] > 1:
            issues.append("duplicate_external_id")
        if normalized_email.count("@") != 1:
            issues.append("invalid_sender_email")
        if "T" not in row[4] or not row[4].endswith("Z"):
            issues.append("invalid_received_at")
        clean_claims.append({"external_id": row[0], "sender_email": normalized_email, "subject": row[2], "body": row[3], "received_at_raw": row[4], "source_copy_count": row[5], "data_quality_issues": issues})
    return clean_claims

def print_clean_preview(source_claims, clean_claims):
    print(f"Clean preview: {len(source_claims)} source rows -> {len(clean_claims)} unique claims")
    for claim in clean_claims:
        print(json.dumps({"external_id": claim["external_id"], "source_copy_count": claim["source_copy_count"], "data_quality_issues": claim["data_quality_issues"]}))

def print_clean_preview(source_claims, clean_claims):
    print(f"Clean preview: {len(source_claims)} source rows -> {len(clean_claims)} unique claims")
    for claim in clean_claims:
        print(json.dumps({"external_id": claim["external_id"], "source_copy_count": claim["source_copy_count"], "data_quality_issues": claim["data_quality_issues"]}))
        
def run_pipeline(clean_only=False):
    database_url = require_environment_variable("DATABASE_URL")
    source_url = os.getenv("SOURCE_API_URL", DEFAULT_SOURCE_API_URL)
    run_id = str(uuid.uuid4())
    source_claims = fetch_source_claims(source_url)
    clean_claims = stage_and_clean_claims(database_url, source_claims, run_id)
    if clean_only:
        print_clean_preview(source_claims, clean_claims)
        return

if __name__ == "__main__":
    run_pipeline(clean_only="--clean-only" in sys.argv[1:])                
        