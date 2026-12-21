import json
import os
import psycopg
from dotenv import load_dotenv
from fastapi import FastAPI

load_dotenv()

app = FastAPI(
    title="ClaimFlow AI",
    version="1.0.0",
    description="Synthetic insurance claim ingestion, cleaning, and human-reviewed AI triage.",
)

SYNTHETIC_CLAIMS = [
    {"external_id": "CLM-1001", "sender_email": "alex.rivera@example.com", "received_at": "2026-09-18T20:10:00Z", "subject": "Kitchen pipe leak", "body": "Policy POL-H10001. A pipe burst under the kitchen sink on 2026-09-18. Water reached two cabinets. The supply is shut off."},
    {"external_id": "CLM-1002", "sender_email": "jamie.chen@example.com", "received_at": "2026-09-18T21:05:00Z", "subject": "Car accident claim", "body": "My vehicle was hit from behind today. Policy POL-A20002. No injuries were reported. The rear bumper is damaged."},
    {"external_id": "CLM-1002", "sender_email": "Jamie.Chen@Example.com ", "received_at": "2026-09-18T21:22:00Z", "subject": "Update: car accident claim", "body": "Update for policy POL-A20002: the collision happened on 2026-09-18. The vehicle is drivable and no injuries were reported."},
    {"external_id": "CLM-1003", "sender_email": "taylor.morgan@example.com", "received_at": "2026-09-18T22:15:00Z", "subject": "Missing suitcase", "body": "My checked suitcase did not arrive after my flight on 2026-09-17. I do not have my travel policy number with me."},
    {"external_id": "CLM-1004", "sender_email": "maria.santos.example.com", "received_at": "2026-09-18T23:40:00Z", "subject": "Bicycle stolen from garage", "body": "Policy POL-H40004. My locked bicycle was taken from the shared garage on 2026-09-18. I have filed a police report."},
    {"external_id": "CLM-1005", "sender_email": "noah.patel@example.com", "received_at": "yesterday evening", "subject": "Storm damage to parked car", "body": "Policy POL-A50005. A tree branch cracked the windshield while the car was parked. The incident date was 2026-09-18."},
]


@app.get("/")
def root():
    return {
        "service": "ClaimFlow AI",
        "status": "ready",
        "documentation": "/docs",
        "source_claims": "/source/claims",
        "processed_claims": "/claims",
        "pipeline_runs": "/runs",
    }


@app.get("/source/claims")
def source_claims():
    return {"count": len(SYNTHETIC_CLAIMS), "claims": SYNTHETIC_CLAIMS}


def get_database_url():
    return os.getenv("DATABASE_URL")


@app.get("/claims")
def list_claims():
    database_url = get_database_url()
    if not database_url:
        return {"status": "not_configured", "claims": []}
    try:
        with psycopg.connect(database_url) as conn:
            with conn.cursor() as cur:
                cur.execute(
                    """SELECT external_id, sender_email, subject, received_at_raw, source_copy_count, data_quality_issues, policy_number, incident_date, claim_type, urgency, summary, missing_information, needs_human_review, processed_at, run_id FROM processed_claims ORDER BY external_id;"""
                )
                rows = cur.fetchall()
    except Exception as exc:
        return {"status": "not_ready", "detail": type(exc).__name__, "claims": []}
    claims = []
    for row in rows:
        claims.append({
            "external_id": row[0],
            "sender_email": row[1],
            "subject": row[2],
            "received_at_raw": row[3],
            "source_copy_count": row[4],
            "data_quality_issues": json.loads(row[5]),
            "policy_number": row[6],
            "incident_date": row[7],
            "claim_type": row[8],
            "urgency": row[9],
            "summary": row[10],
            "missing_information": json.loads(row[11]),
            "needs_human_review": row[12],
            "processed_at": str(row[13]),
            "run_id": row[14],
        })
    return {"status": "ready", "count": len(claims), "claims": claims}


@app.get("/runs")
def list_runs():
    database_url = get_database_url()
    if not database_url:
        return {"status": "not_configured", "runs": []}
    try:
        with psycopg.connect(database_url) as conn:
            with conn.cursor() as cur:
                cur.execute(
                    """SELECT run_id, completed_at, source_count, clean_count, review_count, status FROM pipeline_runs ORDER BY completed_at DESC LIMIT 10;"""
                )
                rows = cur.fetchall()
    except Exception as exc:
        return {"status": "not_ready", "detail": type(exc).__name__, "runs": []}
    runs = [
        {
            "run_id": row[0],
            "completed_at": str(row[1]),
            "source_count": row[2],
            "clean_count": row[3],
            "review_count": row[4],
            "status": row[5],
        }
        for row in rows
    ]
    return {"status": "ready", "count": len(runs), "runs": runs}