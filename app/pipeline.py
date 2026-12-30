# Deduplication Engine, Storage & JSON/CSV Export


import csv
import json
from pathlib import Path
import sqlite3
from typing import Any

from app.schemas import (
    IngestionSummary,
    NormalizedLead,
    normalize_github_issue,
)


class LeadPipelineStore:
    """Idempotent persistence layer backed by SQLite.

    Drop-in portable for Postgres.
    """

    def __init__(self, db_path: str = "pipeline_data.db") -> None:
        self.db_path = db_path
        self._init_schema()

    def _connect(self) -> sqlite3.Connection:
        conn = sqlite3.connect(self.db_path)
        conn.row_factory = sqlite3.Row
        return conn

    def _init_schema(self) -> None:
        with self._connect() as conn:
            conn.execute("""
                CREATE TABLE IF NOT EXISTS leads (
                    fingerprint TEXT PRIMARY KEY,
                    external_id TEXT UNIQUE NOT NULL,
                    source TEXT NOT NULL,
                    title TEXT NOT NULL,
                    estimated_value_usd REAL NOT NULL,
                    tags_json TEXT NOT NULL,
                    author TEXT NOT NULL,
                    url TEXT NOT NULL,
                    published_at TEXT NOT NULL
                )
                """)

    def upsert_many(self, records: list[NormalizedLead]) -> tuple[int, int]:
        """Insert unique leads and skip duplicates.

        Duplicates are matched by fingerprint and external_id.
        """
        inserted = 0
        duplicates = 0

        with self._connect() as conn:
            for item in records:
                cursor = conn.execute(
                    """
                    INSERT OR IGNORE INTO leads (
                        fingerprint, external_id, source, title,
                        estimated_value_usd, tags_json, author, url,
                        published_at
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        item.fingerprint,
                        item.external_id,
                        item.source,
                        item.title,
                        item.estimated_value_usd,
                        json.dumps(item.tags),
                        item.author,
                        item.url,
                        item.published_at.isoformat(),
                    ),
                )
                if cursor.rowcount == 1:
                    inserted += 1
                else:
                    duplicates += 1

        return inserted, duplicates

    def list_all(self) -> list[NormalizedLead]:
        with self._connect() as conn:
            rows = conn.execute(
                "SELECT * FROM leads ORDER BY published_at DESC"
            ).fetchall()

        return [
            NormalizedLead(
                fingerprint=row["fingerprint"],
                external_id=row["external_id"],
                source=row["source"],
                title=row["title"],
                estimated_value_usd=row["estimated_value_usd"],
                tags=json.loads(row["tags_json"]),
                author=row["author"],
                url=row["url"],
                published_at=row["published_at"],
            )
            for row in rows
        ]


def export_reports(
    records: list[NormalizedLead], export_dir: str = "exports"
) -> tuple[str, str]:
    out_dir = Path(export_dir)
    out_dir.mkdir(parents=True, exist_ok=True)

    json_path = out_dir / "latest_report.json"
    csv_path = out_dir / "latest_report.csv"

    serialized = [record.model_dump(mode="json") for record in records]
    json_path.write_text(json.dumps(serialized, indent=2), encoding="utf-8")

    fieldnames = [
        "fingerprint",
        "external_id",
        "source",
        "title",
        "estimated_value_usd",
        "tags",
        "author",
        "url",
        "published_at",
    ]
    with csv_path.open("w", newline="", encoding="utf-8") as handle:
        writer = csv.DictWriter(handle, fieldnames=fieldnames)
        writer.writeheader()
        for row in serialized:
            row["tags"] = "|".join(row["tags"])
            writer.writerow(row)

    return str(json_path), str(csv_path)


def run_ingestion_batch(
    raw_items: list[dict[str, Any]],
    store: LeadPipelineStore,
    export_dir: str = "exports",
) -> IngestionSummary:
    normalized: list[NormalizedLead] = []
    for raw in raw_items:
        try:
            normalized.append(normalize_github_issue(raw))
        except Exception:
            continue

    inserted, duplicates = store.upsert_many(normalized)
    all_records = store.list_all()
    json_path, csv_path = export_reports(all_records, export_dir=export_dir)

    return IngestionSummary(
        fetched_count=len(raw_items),
        valid_count=len(normalized),
        inserted_count=inserted,
        duplicates_skipped=duplicates,
        json_export_path=json_path,
        csv_export_path=csv_path,
    )
