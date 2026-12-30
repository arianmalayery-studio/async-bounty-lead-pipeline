# Pydantic Validation, Normalization & Fingerprinting

from datetime import datetime
import hashlib
import re
from typing import Any

from pydantic import BaseModel, Field, field_validator


class NormalizedLead(BaseModel):
    fingerprint: str
    external_id: str
    source: str = "github_issues"
    title: str
    estimated_value_usd: float = Field(default=0.0, ge=0.0)
    tags: list[str] = Field(default_factory=list)
    author: str
    url: str
    published_at: datetime

    @field_validator("title")
    @classmethod
    def clean_title(cls, value: str) -> str:
        return " ".join(value.split()).strip()

    @field_validator("tags")
    @classmethod
    def normalize_tags(cls, values: list[str]) -> list[str]:
        return sorted({tag.strip().lower() for tag in values if tag.strip()})


def extract_dollar_amount(title: str) -> float:
    match = re.search(r"\$\s*(\d+(?:,\d{3})*(?:\.\d{2})?)", title)
    if not match:
        return 0.0
    return float(match.group(1).replace(",", ""))


def compute_fingerprint(source: str, title: str, url: str) -> str:
    canonical = (
        f"{source.lower()}|"
        f"{' '.join(title.lower().split())}|"
        f"{url.strip().lower()}"
    )
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()[:32]


def normalize_github_issue(raw: dict[str, Any]) -> NormalizedLead:
    title = " ".join(str(raw.get("title", "")).split()).strip()
    url = str(raw.get("html_url", "")).strip()
    labels = [
        lbl["name"]
        for lbl in raw.get("labels", [])
        if isinstance(lbl, dict) and "name" in lbl
    ]
    user = raw.get("user") or {}

    return NormalizedLead(
        fingerprint=compute_fingerprint("github_issues", title, url),
        external_id=f"gh-{raw['id']}",
        source="github_issues",
        title=title,
        estimated_value_usd=extract_dollar_amount(title),
        tags=labels,
        author=str(user.get("login", "unknown")),
        url=url,
        published_at=raw["created_at"],
    )


class IngestionSummary(BaseModel):
    fetched_count: int
    valid_count: int
    inserted_count: int
    duplicates_skipped: int
    json_export_path: str
    csv_export_path: str
