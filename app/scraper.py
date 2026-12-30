# Async HTTPX with Rate-Limit & Exponential Backoff

import asyncio
from typing import Any

import httpx


class RateLimitOrUpstreamError(Exception):
    """Raised when upstream API exhausts all retry attempts."""


async def fetch_with_retries(
    url: str,
    headers: dict[str, str] | None = None,
    max_retries: int = 3,
    base_delay: float = 0.5,
    client: httpx.AsyncClient | None = None,
) -> dict[str, Any]:
    """Fetch JSON, honoring 429 Retry-After and backing off on 5xx."""
    request_headers = {"Accept": "application/vnd.github+json"}
    if headers:
        request_headers.update(headers)

    owns_client = client is None
    active_client = client or httpx.AsyncClient(timeout=15.0)

    try:
        for attempt in range(max_retries + 1):
            try:
                response = await active_client.get(
                    url, headers=request_headers
                )

                if response.status_code == 429:
                    if attempt == max_retries:
                        raise RateLimitOrUpstreamError(
                            "Rate limit (429) exceeded after max retries."
                        )
                    retry_after = response.headers.get("Retry-After")
                    wait_seconds = (
                        float(retry_after)
                        if retry_after and retry_after.isdigit()
                        else base_delay * (2**attempt)
                    )
                    await asyncio.sleep(wait_seconds)
                    continue

                if response.status_code >= 500:
                    if attempt == max_retries:
                        raise RateLimitOrUpstreamError(
                            f"Upstream server error {response.status_code}."
                        )
                    await asyncio.sleep(base_delay * (2**attempt))
                    continue

                response.raise_for_status()
                return response.json()

            except (httpx.TimeoutException, httpx.NetworkError) as exc:
                if attempt == max_retries:
                    raise RateLimitOrUpstreamError(
                        f"Network failure after {max_retries} retries: {exc}"
                    ) from exc
                await asyncio.sleep(base_delay * (2**attempt))

        raise RateLimitOrUpstreamError("Unexpected retry termination.")
    finally:
        if owns_client:
            await active_client.aclose()
