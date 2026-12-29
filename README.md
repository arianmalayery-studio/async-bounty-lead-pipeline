# Async Web Scraper & Lead/Bounty Data Pipeline (FastAPI + HTTPX)

**Studio Reference Architecture — Creative Solutions Studio (`arianmalayery-studio`)**

A production-grade asynchronous ingestion microservice built with **FastAPI**, **HTTPX**, **asyncio**, and **Pydantic v2**. It polls public APIs (configured out-of-the-box for open-source Python bounties via the GitHub Issues API), enforces rate-limit and exponential-backoff retries, normalizes messy payloads, eliminates duplicate records via deterministic SHA-256 fingerprinting, and exports clean JSON/CSV deliverables or persists records to PostgreSQL/SQLite.

---

## System Architecture

```text
+-----------------------+      Async HTTPX       +--------------------------+
|   Public REST APIs    | ---------------------> |   Resilient Fetcher      |
| (GitHub / Directories)|   (429 Retry-After +   |  (app/scraper.py)        |
+-----------------------+   Exponential Backoff) +--------------------------+
                                                              |
                                                              v
+-----------------------+      Deduplication     +--------------------------+
|  PostgreSQL / SQLite  | <--------------------- |  Pydantic Normalizer &   |
|  Idempotent Store     |   SHA-256 Fingerprint  |  Schema Validator        |
+-----------------------+   + External ID Check  |  (app/schemas.py)        |
            |                                    +--------------------------+
            v
+-----------------------+
| Clean Deliverables    |
| - /exports/leads.json |
| - /exports/leads.csv  |
+-----------------------+
```

---

## Before & After Data Transformation

### Raw Upstream API Payload (Before)
Noisy nested JSON containing redundant metadata, inconsistent whitespace, missing bounty estimates, and duplicate cross-posted issues:

```json
{
  "id": 294810294,
  "html_url": "https://github.com/org/repo/issues/42",
  "title": "   [BOUNTY - $150]   Fix async connection pool leak in worker   ",
  "state": "open",
  "user": { "login": "maintainer_dev", "id": 99123, "avatar_url": "..." },
  "labels": [{ "name": "bounty" }, { "name": "python" }, { "name": "bug" }],
  "created_at": "2026-12-20T14:22:09Z",
  "body": "Long raw markdown description with stack traces..."
}
```

### Normalized & Deduplicated Output (After — JSON / CSV)
Validated against Pydantic schemas, stripped of noise, tagged with a deterministic fingerprint, and ready for CRM or database ingestion:

```json
{
  "fingerprint": "8f4e9c1a7b2d6e04f3a1c9b8d7e6f5a4",
  "external_id": "gh-294810294",
  "source": "github_issues",
  "title": "[BOUNTY - $150] Fix async connection pool leak in worker",
  "estimated_value_usd": 150.0,
  "tags": ["bounty", "bug", "python"],
  "author": "maintainer_dev",
  "url": "https://github.com/org/repo/issues/42",
  "published_at": "2026-12-20T14:22:09+00:00"
}
```

---

## Quickstart

```bash
# 1. Create and activate virtual environment
python -m venv .venv
source .venv/bin/activate  # Windows: .venv\Scripts\activate

# 2. Install dependencies
pip install -r requirements.txt

# 3. Run the FastAPI service
uvicorn app.main:app --port 8000

# 4. Run the automated test suite
pytest -v
```

## API Endpoints

* **`POST /api/v1/ingest`** — Triggers an async fetch, validates schemas, deduplicates records, persists new items, and writes `exports/latest_report.json` and `exports/latest_report.csv`.
* **`GET /api/v1/records`** — Returns all deduplicated records currently stored in the database.
* **`GET /health`** — Service health and database status check.
