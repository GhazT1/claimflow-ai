# ClaimFlow AI

ClaimFlow AI pulls synthetic claim emails from an API, cleans them with PostgreSQL, extracts structured fields with Claude, and routes uncertain records to human review. It does not approve coverage, assign liability, detect fraud, or authorize payments.

## Live demo
- API documentation: `[https://YOUR-SERVICE.onrender.com/docs](https://YOUR-SERVICE.onrender.com/docs)`
- Raw source records: `[https://YOUR-SERVICE.onrender.com/source/claims](https://YOUR-SERVICE.onrender.com/source/claims)`
- Processed claims: `[https://YOUR-SERVICE.onrender.com/claims](https://YOUR-SERVICE.onrender.com/claims)`
- Pipeline runs: `[https://YOUR-SERVICE.onrender.com/runs](https://YOUR-SERVICE.onrender.com/runs)`

## Architecture

```mermaid
flowchart LR
    A[Render Web Service] -->|Synthetic claims JSON| B[Render Cron Job]
    B -->|Raw rows| C[(Neon Postgres)]
    C -->|Deduplicated rows| B
    B -->|Structured extraction| D[Claude API]
    B -->|Processed claims and run metrics| C
    C -->|Recruiter-facing JSON| A