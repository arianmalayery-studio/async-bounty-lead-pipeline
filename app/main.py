# FastAPI Service

# FastAPI Service

import os
from urllib.parse import urlparse

from fastapi import FastAPI, HTTPException
import httpx

from app.pipeline import LeadPipelineStore, run_ingestion_batch
from app.schemas import IngestionSummary, NormalizedLead
from app.scraper import RateLimitOrUpstreamError, fetch_with_retries

ALLOWED_HOST = "api.github.com"
DEFAULT_API_URL = (
    "https://api.github.com/search/issues"
    "?q=label:bounty+language:python+state:open&per_page=20"
)

app = FastAPI(
    title="Async Bounty & Lead Data Pipeline",
    description=(
        "Asynchronous ingestion, Pydantic normalization, "
        "deduplication, and JSON/CSV export API."
    ),
    version="1.0.0",
)

store = LeadPipelineStore(
    db_path=os.getenv("DATABASE_PATH", "pipeline_data.db")
)


def _validate_github_url(target_url: str) -> None:
    error = HTTPException(
        status_code=400,
        detail="target_url must be https://api.github.com/search/issues",
    )
    try:
        parsed = urlparse(target_url)
    except ValueError as exc:
        raise error from exc

    if (
        parsed.scheme != "https"
        or parsed.netloc != ALLOWED_HOST
        or parsed.path != "/search/issues"
    ):
        raise error


@app.get("/health")
async def health_check() -> dict[str, str]:
    return {"status": "ok", "service": "async-bounty-lead-pipeline"}


@app.post("/api/v1/ingest", response_model=IngestionSummary)
async def trigger_ingestion(
    target_url: str = DEFAULT_API_URL,
) -> IngestionSummary:
    _validate_github_url(target_url)

    headers: dict[str, str] = {}
    token = os.getenv("GITHUB_TOKEN")
    if token:
        headers["Authorization"] = f"Bearer {token}"

    try:
        payload = await fetch_with_retries(
            url=target_url, headers=headers
        )
    except RateLimitOrUpstreamError as exc:
        raise HTTPException(status_code=502, detail=str(exc)) from exc
    except httpx.HTTPStatusError as exc:
        raise HTTPException(
            status_code=502,
            detail=f"GitHub returned {exc.response.status_code}.",
        ) from exc

    raw_items = payload.get("items", [])
    return run_ingestion_batch(
        raw_items=raw_items,
        store=store,
        export_dir=os.getenv("EXPORT_DIR", "exports"),
    )


@app.get("/api/v1/records", response_model=list[NormalizedLead])
async def get_records() -> list[NormalizedLead]:
    return store.list_all()
