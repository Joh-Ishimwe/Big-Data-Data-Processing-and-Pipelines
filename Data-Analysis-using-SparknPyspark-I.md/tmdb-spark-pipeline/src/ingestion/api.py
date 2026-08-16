"""TMDB API client with production-grade failure handling.

Design rules baked in here:
  1. Every network call has a timeout. A call without a timeout can hang
     forever and freeze the whole pipeline.
  2. Transient failures (timeout, connection reset, 5xx, 429) are retried with
     exponential backoff + jitter.
  3. Permanent failures (404 = no such movie, 401 = bad key) are NOT retried.
     Retrying them just wastes time and quota.
  4. One bad movie never kills the run: fetch_many() collects failures and
     keeps going.
"""
from __future__ import annotations

import random
import time
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime
from typing import Any, Dict, Iterable, List, Optional, Tuple

import requests

from src.monitoring.logging import get_logger
from src.utils.constants import PERMANENT_HTTP_STATUSES, TRANSIENT_HTTP_STATUSES

log = get_logger(__name__)


class PermanentAPIError(Exception):
    """The request will never succeed as written (bad id, bad credentials)."""


class TransientAPIError(Exception):
    """The request failed for a reason that may disappear on a retry.

    retry_after carries a server-suggested wait time (from a 429's
    Retry-After header) so the backoff loop can honour it instead of
    guessing.
    """

    def __init__(self, message: str, retry_after: Optional[float] = None) -> None:
        super().__init__(message)
        self.retry_after = retry_after


def _parse_retry_after(value: Optional[str]) -> Optional[float]:
    """Parse a Retry-After header: either delay-seconds or an HTTP-date.

    Returns None if the header is absent or unparseable — the caller falls
    back to its own exponential backoff in that case.
    """
    if not value:
        return None
    value = value.strip()
    if value.isdigit():
        return float(value)
    try:
        target = parsedate_to_datetime(value)
    except (TypeError, ValueError):
        return None
    if target.tzinfo is None:
        target = target.replace(tzinfo=timezone.utc)
    return max((target - datetime.now(timezone.utc)).total_seconds(), 0.0)


class TMDBClient:
    def __init__(self, cfg: Dict[str, Any]) -> None:
        api_cfg = cfg["api"]
        self.base_url: str = api_cfg["base_url"].rstrip("/")
        self.timeout: Tuple[float, float] = (
            api_cfg["connect_timeout"], api_cfg["read_timeout"]
        )
        self.max_retries: int = api_cfg["max_retries"]
        self.backoff_base: float = api_cfg["backoff_base"]
        self.backoff_max: float = api_cfg["backoff_max"]
        self.rate_limit_sleep: float = api_cfg.get("rate_limit_sleep", 0.0)
        # If this many ids in a row exhaust their retries, the API itself is
        # almost certainly down (bad key, outage) rather than 5 unlucky movies.
        # Stop hammering it and fail the rest fast instead of retrying each
        # remaining id to exhaustion one by one.
        self.circuit_breaker_threshold: int = api_cfg.get("circuit_breaker_threshold", 5)

        self.bearer_token = cfg["secrets"].get("bearer_token")
        self.api_key = cfg["secrets"].get("api_key")

        # A Session reuses the TCP connection across calls: faster and kinder
        # to the server than opening a new one every time.
        self.session = requests.Session()
        headers = {"Accept": "application/json",
                   "User-Agent": "tmdb-spark-pipeline/0.1"}
        if self.bearer_token:
            headers["Authorization"] = f"Bearer {self.bearer_token}"
        self.session.headers.update(headers)

    # ------------------------------------------------------------------ #
    # Low level
    # ------------------------------------------------------------------ #
    def _request(self, path: str, params: Optional[Dict[str, Any]] = None) -> Dict[str, Any]:
        """Do ONE HTTP call. Classify any failure. No retrying here."""
        params = dict(params or {})
        if not self.bearer_token and self.api_key:
            params["api_key"] = self.api_key

        url = f"{self.base_url}/{path.lstrip('/')}"
        try:
            resp = self.session.get(url, params=params, timeout=self.timeout)
        except requests.Timeout as exc:
            raise TransientAPIError(f"Timeout calling {url}") from exc
        except requests.ConnectionError as exc:
            raise TransientAPIError(f"Connection error calling {url}") from exc
        except requests.RequestException as exc:
            raise PermanentAPIError(f"Malformed request to {url}: {exc}") from exc

        if resp.status_code == 200:
            try:
                return resp.json()
            except ValueError as exc:
                # A 200 that is not JSON usually means a proxy/error page.
                raise TransientAPIError(f"Non-JSON body from {url}") from exc

        if resp.status_code in PERMANENT_HTTP_STATUSES:
            raise PermanentAPIError(f"HTTP {resp.status_code} for {url}: {resp.text[:200]}")
        if resp.status_code in TRANSIENT_HTTP_STATUSES:
            retry_after = _parse_retry_after(resp.headers.get("Retry-After"))
            raise TransientAPIError(f"HTTP {resp.status_code} for {url}", retry_after=retry_after)
        # Unknown code: treat as transient once rather than losing the record.
        raise TransientAPIError(f"Unexpected HTTP {resp.status_code} for {url}")

    def _request_with_retry(self, path: str,
                            params: Optional[Dict[str, Any]] = None) -> Dict[str, Any]:
        """Retry transient failures with exponential backoff + jitter.

        Backoff = wait longer after each failure (1s, 2s, 4s, 8s ...) so a
        struggling server gets room to recover.
        Jitter = a small random offset so 100 parallel workers do not all retry
        at the exact same millisecond (a 'thundering herd').
        """
        attempt = 0
        while True:
            try:
                return self._request(path, params)
            except PermanentAPIError:
                raise  # never retry
            except TransientAPIError as exc:
                attempt += 1
                if attempt > self.max_retries:
                    log.error("Giving up after retries",
                              extra={"context": {"path": path, "attempts": attempt,
                                                 "error": str(exc)}})
                    raise
                wait = min(self.backoff_base * (2 ** (attempt - 1)), self.backoff_max)
                wait += random.uniform(0, wait * 0.1)
                if exc.retry_after is not None:
                    # The server told us exactly how long to wait (e.g. a 429
                    # rate limit) — that overrides our own guess, never shortens it.
                    wait = max(wait, exc.retry_after)
                log.warning("Transient failure, retrying",
                            extra={"context": {"path": path, "attempt": attempt,
                                               "sleep_seconds": round(wait, 2),
                                               "error": str(exc)}})
                time.sleep(wait)

    # ------------------------------------------------------------------ #
    # High level
    # ------------------------------------------------------------------ #
    def fetch_movie(self, movie_id: int) -> Dict[str, Any]:
        """Fetch one movie plus its credits in a single call.

        append_to_response=credits asks TMDB to bundle the cast/crew payload
        into the same response — one round trip instead of two.
        """
        data = self._request_with_retry(f"movie/{movie_id}",
                                        params={"append_to_response": "credits"})
        if self.rate_limit_sleep:
            time.sleep(self.rate_limit_sleep)
        return data

    def fetch_many(self, movie_ids: Iterable[int]
                   ) -> Tuple[List[Dict[str, Any]], List[Dict[str, Any]]]:
        """Fetch many movies. Returns (successes, failures).

        A failure is recorded and the loop continues — a single missing id
        (like 0) must never abort the run. Duplicate ids are fetched once.
        If too many ids in a row exhaust their retries, the circuit breaker
        opens and the rest are skipped rather than retried to exhaustion.
        """
        ids = list(dict.fromkeys(movie_ids))  # de-dupe, keep first-seen order

        ok: List[Dict[str, Any]] = []
        failed: List[Dict[str, Any]] = []
        consecutive_transient_failures = 0
        for index, movie_id in enumerate(ids):
            if consecutive_transient_failures >= self.circuit_breaker_threshold:
                remaining = ids[index:]
                log.error(
                    "Circuit breaker open: aborting remaining fetches",
                    extra={"context": {"consecutive_failures": consecutive_transient_failures,
                                       "remaining_ids": remaining}},
                )
                failed.extend(
                    {"movie_id": mid, "reason": "circuit_open",
                     "error": "Aborted after repeated transient failures"}
                    for mid in remaining
                )
                break
            try:
                ok.append(self.fetch_movie(movie_id))
                consecutive_transient_failures = 0
                log.debug("Fetched movie", extra={"context": {"movie_id": movie_id}})
            except PermanentAPIError as exc:
                # Specific to this id (e.g. a 404) — not a sign the API itself
                # is unhealthy, so it does not move the circuit breaker either way.
                failed.append({"movie_id": movie_id, "reason": "permanent",
                               "error": str(exc)})
                # movie_id is in the message itself, not just the context, so it
                # survives even where the (long, raw-API-body) context gets
                # dropped from the console -- see ConsoleFormatter.
                log.warning(f"Movie {movie_id} not found or rejected by the API",
                            extra={"context": {"error": str(exc)}})
            except TransientAPIError as exc:
                consecutive_transient_failures += 1
                failed.append({"movie_id": movie_id, "reason": "transient_exhausted",
                               "error": str(exc)})
                log.error(f"Movie {movie_id} failed after all retries",
                          extra={"context": {"error": str(exc)}})
        log.info(f"Fetched {len(ok)}/{len(ids)} movies")
        return ok, failed

    def close(self) -> None:
        self.session.close()

    def __enter__(self) -> "TMDBClient":
        return self

    def __exit__(self, *exc_info) -> None:
        self.close()
