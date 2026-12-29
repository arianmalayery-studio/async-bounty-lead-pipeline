# FastAPI Service

import os

from fastapi import FastAPI, HTTPException

from app.pipeline import LeadPipelineStore, run_ingestion_batch
from app.schemas import IngestionSummary, NormalizedLead
from app.scraper import RateLimitOrUpstreamError, fetch_with_retries

DEFAULT_API_URL = (
    "https://api.github.com/search/issues"
    "?q=label:bounty+language:python+state:open&per_page=20"
)

app = FastAPI(
    title="Async Bounty & Lead Data Pipeline",
    description="Asynchronous ingestion, Pydantic normalization, deduplication, and JSON/CSV export API.",
    version="1.0.0",
)

store = LeadPipelineStore(db_path=os.getenv("DATABASE_PATH", "pipeline_data.db"))


@app.get("/health")
async def health_check() -> dict[str, str]:
    return {"status": "ok", "service": "async-bounty-lead-pipeline"}


@app.post("/api/v1/ingest", response_model=IngestionSummary)
async def trigger_ingestion(target_url: str = DEFAULT_API_URL) -> IngestionSummary:
    headers: dict[str, str] = {}
    token = os.getenv("GITHUB_TOKEN")
    if token:
        headers["Authorization"] = f"Bearer {token}"

    try:
        payload = await fetch_with_retries(url=target_url, headers=headers)
    except RateLimitOrUpstreamError as exc:
        raise HTTPException(status_code=502, detail=str(exc)) from exc

    raw_items = payload.get("items", [])
    return run_ingestion_batch(
        raw_items=raw_items,
        store=store,
        export_dir=os.getenv("EXPORT_DIR", "exports"),
    )


@app.get("/api/v1/records", response_model=list[NormalizedLead])
async def get_records() -> list[NormalizedLead]:
    return store.list_all()
