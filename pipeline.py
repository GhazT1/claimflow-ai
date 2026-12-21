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
DEFAULT_SOURCE_API_URL = "[http://127.0.0.1:8000/source/claims](http://127.0.0.1:8000/source/claims)"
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


class ClaimTriage(BaseModel):
    policy_number: str
    incident_date: str
    claim_type: str
    urgency: str
    summary: str
    missing_information: list[str]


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
            cur.executemany(
                """INSERT INTO raw_claims (external_id, sender_email, received_at_raw, subject, body, run_id) VALUES (%s, %s, %s, %s, %s, %s);""",
                [
                    (
                        claim["external_id"],
                        claim["sender_email"],
                        claim["received_at"],
                        claim["subject"],
                        claim["body"],
                        run_id,
                    )
                    for claim in source_claims
                ],
            )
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
        clean_claims.append({
            "external_id": row[0],
            "sender_email": normalized_email,
            "subject": row[2],
            "body": row[3],
            "received_at_raw": row[4],
            "source_copy_count": row[5],
            "data_quality_issues": issues,
        })
    return clean_claims


def triage_claim(client, claim):
    prompt = f"""You are extracting fields from a fictional insurance claim email for a software demo.
Do not approve or deny coverage. Do not assign liability. Do not detect fraud. Do not recommend or authorize payment. Extract information and identify what a human must review.
Use one of these lowercase claim types: auto, property, travel, liability, other.
Use one of these lowercase urgency levels: low, medium, high.
Use the string unknown when the policy number or incident date is not present.
Keep the summary to one sentence. List every important missing detail in missing_information.

Claim record: {json.dumps(claim, indent=2)}"""
    response = client.messages.parse(
        model=MODEL_ID,
        max_tokens=1024,
        messages=[{"role": "user", "content": prompt}],
        output_format=ClaimTriage,
    )
    triage = response.parsed_output
    if triage is None:
        raise RuntimeError("Claude returned no parsed output")
    data = triage.model_dump()
    policy_number = data["policy_number"].strip() or "unknown"
    incident_date = data["incident_date"].strip() or "unknown"
    claim_type = data["claim_type"].strip().lower()
    urgency = data["urgency"].strip().lower()
    missing_information = [item.strip() for item in data["missing_information"] if item.strip()]
    if claim_type not in ALLOWED_CLAIM_TYPES:
        claim_type = "other"
        missing_information.append("claim type requires confirmation")
    if urgency not in ALLOWED_URGENCY_LEVELS:
        urgency = "medium"
        missing_information.append("urgency requires confirmation")
    needs_human_review = bool(
        claim["data_quality_issues"]
        or missing_information
        or policy_number.lower() == "unknown"
        or incident_date.lower() == "unknown"
    )
    return {
        **claim,
        "policy_number": policy_number,
        "incident_date": incident_date,
        "claim_type": claim_type,
        "urgency": urgency,
        "summary": data["summary"].strip(),
        "missing_information": missing_information,
        "needs_human_review": needs_human_review,
    }


def save_processed_claims(database_url, processed_claims, run_id, source_count):
    review_count = sum(1 for claim in processed_claims if claim["needs_human_review"])
    with psycopg.connect(database_url) as conn:
        with conn.cursor() as cur:
            cur.execute("DELETE FROM processed_claims;")
            cur.executemany(
                """INSERT INTO processed_claims (external_id, sender_email, subject, received_at_raw, source_copy_count, data_quality_issues, policy_number, incident_date, claim_type, urgency, summary, missing_information, needs_human_review, run_id) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s);""",
                [
                    (
                        claim["external_id"],
                        claim["sender_email"],
                        claim["subject"],
                        claim["received_at_raw"],
                        claim["source_copy_count"],
                        json.dumps(claim["data_quality_issues"]),
                        claim["policy_number"],
                        claim["incident_date"],
                        claim["claim_type"],
                        claim["urgency"],
                        claim["summary"],
                        json.dumps(claim["missing_information"]),
                        claim["needs_human_review"],
                        run_id,
                    )
                    for claim in processed_claims
                ],
            )
            cur.execute(
                """INSERT INTO pipeline_runs (run_id, source_count, clean_count, review_count, status) VALUES (%s, %s, %s, %s, %s);""",
                (run_id, source_count, len(processed_claims), review_count, "successful"),
            )
    return review_count


def print_clean_preview(source_claims, clean_claims):
    print(f"Clean preview: {len(source_claims)} source rows -> {len(clean_claims)} unique claims")
    for claim in clean_claims:
        print(json.dumps({
            "external_id": claim["external_id"],
            "source_copy_count": claim["source_copy_count"],
            "data_quality_issues": claim["data_quality_issues"],
        }))


def run_pipeline(clean_only=False):
    database_url = require_environment_variable("DATABASE_URL")
    source_url = os.getenv("SOURCE_API_URL", DEFAULT_SOURCE_API_URL)
    run_id = str(uuid.uuid4())
    source_claims = fetch_source_claims(source_url)
    clean_claims = stage_and_clean_claims(database_url, source_claims, run_id)
    if clean_only:
        print_clean_preview(source_claims, clean_claims)
        return
    require_environment_variable("ANTHROPIC_API_KEY")
    client = Anthropic()
    processed_claims = [triage_claim(client, claim) for claim in clean_claims]
    review_count = save_processed_claims(database_url, processed_claims, run_id, len(source_claims))
    print(f"Pipeline complete: {len(source_claims)} source rows -> {len(processed_claims)} clean claims; {review_count} need human review.")


if __name__ == "__main__":
    run_pipeline(clean_only="--clean-only" in sys.argv[1:])