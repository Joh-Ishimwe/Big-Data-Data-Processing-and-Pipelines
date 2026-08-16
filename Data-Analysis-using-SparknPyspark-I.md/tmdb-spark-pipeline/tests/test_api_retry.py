"""Tests for the retry / error-classification logic — no real network calls.

We fake the HTTP layer so the test is fast and deterministic. What is being
tested is our decision-making, not requests or TMDB.
"""
from __future__ import annotations

import pytest
import requests

from src.ingestion.api import (
    PermanentAPIError, TMDBClient, TransientAPIError, _parse_retry_after,
)


@pytest.fixture()
def cfg():
    return {
        "api": {"base_url": "https://example.invalid/3", "connect_timeout": 1,
                "read_timeout": 1, "max_retries": 2, "backoff_base": 0.01,
                "backoff_max": 0.02, "rate_limit_sleep": 0},
        "secrets": {"bearer_token": "fake-token", "api_key": None},
    }


class FakeResponse:
    def __init__(self, status_code, payload=None, headers=None):
        self.status_code = status_code
        self._payload = payload or {}
        self.text = "fake body"
        self.headers = headers or {}

    def json(self):
        return self._payload


def test_404_is_permanent_and_not_retried(cfg, monkeypatch):
    calls = {"n": 0}

    def fake_get(*_args, **_kwargs):
        calls["n"] += 1
        return FakeResponse(404)

    client = TMDBClient(cfg)
    monkeypatch.setattr(client.session, "get", fake_get)
    with pytest.raises(PermanentAPIError):
        client._request_with_retry("movie/0")
    assert calls["n"] == 1  # tried exactly once


def test_500_is_retried_then_gives_up(cfg, monkeypatch):
    calls = {"n": 0}

    def fake_get(*_args, **_kwargs):
        calls["n"] += 1
        return FakeResponse(500)

    client = TMDBClient(cfg)
    monkeypatch.setattr(client.session, "get", fake_get)
    with pytest.raises(TransientAPIError):
        client._request_with_retry("movie/1")
    assert calls["n"] == cfg["api"]["max_retries"] + 1  # first try + retries


def test_recovers_after_one_failure(cfg, monkeypatch):
    calls = {"n": 0}

    def fake_get(*_args, **_kwargs):
        calls["n"] += 1
        if calls["n"] == 1:
            raise requests.Timeout("boom")
        return FakeResponse(200, {"id": 1, "title": "Ok"})

    client = TMDBClient(cfg)
    monkeypatch.setattr(client.session, "get", fake_get)
    assert client._request_with_retry("movie/1")["title"] == "Ok"


def test_fetch_many_survives_a_bad_id(cfg, monkeypatch):
    def fake_get(url, **_kwargs):
        if url.endswith("movie/0"):
            return FakeResponse(404)
        return FakeResponse(200, {"id": 1, "title": "Ok"})

    client = TMDBClient(cfg)
    monkeypatch.setattr(client.session, "get", fake_get)
    ok, failed = client.fetch_many([0, 1, 2])
    assert len(ok) == 2 and len(failed) == 1


def test_429_retry_after_seconds_overrides_backoff(cfg, monkeypatch):
    calls = {"n": 0}
    sleeps = []

    def fake_get(*_args, **_kwargs):
        calls["n"] += 1
        if calls["n"] == 1:
            return FakeResponse(429, headers={"Retry-After": "5"})
        return FakeResponse(200, {"id": 1, "title": "Ok"})

    client = TMDBClient(cfg)
    monkeypatch.setattr(client.session, "get", fake_get)
    monkeypatch.setattr("src.ingestion.api.time.sleep", lambda s: sleeps.append(s))

    result = client._request_with_retry("movie/1")

    assert result["title"] == "Ok"
    # backoff_base=0.01 would normally sleep ~0.01s; the server-suggested
    # 5s must win instead of being overridden by our own guess.
    assert sleeps and sleeps[0] >= 5.0


@pytest.mark.parametrize(
    "value, expected",
    [
        (None, None),
        ("", None),
        ("120", 120.0),
        ("not-a-date", None),
    ],
)
def test_parse_retry_after(value, expected):
    assert _parse_retry_after(value) == expected
