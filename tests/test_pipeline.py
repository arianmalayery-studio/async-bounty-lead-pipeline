# Pytest Suite Proving Deduplication & Retries

import httpx
import pytest

from app.pipeline import LeadPipelineStore, run_ingestion_batch
from app.scraper import fetch_with_retries


SAMPLE_PAYLOAD = [
    {
        "id": 1001,
        "html_url": "https://github.com/example/repo/issues/1",
        "title": "  [BOUNTY - $250]   Add async batch export endpoint  ",
        "user": {"login": "alice"},
        "labels": [{"name": "bounty"}, {"name": "Python"}],
        "created_at": "2026-12-20T10:00:00Z",
    },
    # Exact duplicate external ID
    {
        "id": 1001,
        "html_url": "https://github.com/example/repo/issues/1",
        "title": "[BOUNTY - $250] Add async batch export endpoint",
        "user": {"login": "alice"},
        "labels": [{"name": "bounty"}],
        "created_at": "2026-12-20T10:00:00Z",
    },
    # Cross-posted duplicate (different issue ID, identical canonical title + URL)
    {
        "id": 1002,
        "html_url": "https://github.com/example/repo/issues/1",
        "title": "[bounty - $250] add async batch export endpoint",
        "user": {"login": "alice_mirror"},
        "labels": [{"name": "python"}],
        "created_at": "2026-12-20T10:05:00Z",
    },
]


def test_deduplication_and_export(tmp_path) -> None:
    db_file = tmp_path / "test_leads.db"
    export_dir = tmp_path / "exports"
    store = LeadPipelineStore(db_path=str(db_file))

    summary = run_ingestion_batch(
        raw_items=SAMPLE_PAYLOAD,
        store=store,
        export_dir=str(export_dir),
    )

    assert summary.fetched_count == 3
    assert summary.valid_count == 3
    assert summary.inserted_count == 1
    assert summary.duplicates_skipped == 2

    records = store.list_all()
    assert len(records) == 1
    assert records[0].estimated_value_usd == 250.0
    assert records[0].tags == ["bounty", "python"]

    # Re-running the same batch must insert 0 new records
    second_run = run_ingestion_batch(
        raw_items=SAMPLE_PAYLOAD,
        store=store,
        export_dir=str(export_dir),
    )
    assert second_run.inserted_count == 0
    assert second_run.duplicates_skipped == 3


@pytest.mark.asyncio
async def test_rate_limit_retry_recovery() -> None:
    attempts = {"count": 0}

    def handler(request: httpx.Request) -> httpx.Response:
        attempts["count"] += 1
        if attempts["count"] == 1:
            return httpx.Response(429, headers={"Retry-After": "0"})
        return httpx.Response(200, json={"items": [{"id": 7}]})

    transport = httpx.MockTransport(handler)
    async with httpx.AsyncClient(transport=transport) as client:
        data = await fetch_with_retries(
            url="https://api.example.com/bounties",
            max_retries=2,
            base_delay=0.01,
            client=client,
        )

    assert attempts["count"] == 2
    assert data["items"][0]["id"] == 7