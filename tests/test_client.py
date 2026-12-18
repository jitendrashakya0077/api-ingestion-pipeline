"""Retry behaviour, against a real server returning real status codes."""

import pytest

from api_ingest.client import IngestionError, RetryExhausted


def test_a_429_is_retried_and_honours_retry_after(api, fast_client):
    api.faults = [{"page": None, "status": 429, "times": 2, "retry_after": "0"}]
    client = fast_client(api.base_url)
    payload = client.get_json("/v1/orders", {"page": 1, "per_page": 10})
    assert len(payload["data"]) == 10
    assert client.attempts == 3
    assert client.retries == 2


def test_a_transient_500_is_retried(api, fast_client):
    api.faults = [{"page": 1, "status": 500, "times": 1}]
    client = fast_client(api.base_url)
    payload = client.get_json("/v1/orders", {"page": 1, "per_page": 10})
    assert payload["page"] == 1
    assert client.attempts == 2


def test_a_persistent_500_exhausts_its_attempts(api, fast_client):
    api.faults = [{"page": 1, "status": 500, "times": 99}]
    client = fast_client(api.base_url, max_attempts=3)
    with pytest.raises(RetryExhausted) as excinfo:
        client.get_json("/v1/orders", {"page": 1, "per_page": 10})
    assert "HTTP 500" in str(excinfo.value)
    assert client.attempts == 3


def test_a_404_is_not_retried(api, fast_client):
    client = fast_client(api.base_url, max_attempts=5)
    with pytest.raises(IngestionError):
        client.get_json("/v1/does-not-exist")
    assert client.attempts == 1, "retrying a 404 only delays the error"


def test_backoff_grows_and_stays_under_the_ceiling(fast_client):
    client = fast_client("http://127.0.0.1:1", base_delay=0.5, max_delay=4.0)
    delays = [client._backoff(attempt) for attempt in range(1, 8)]
    assert delays[0] <= 0.5
    assert all(delay <= 4.0 for delay in delays)
    assert delays[-1] == pytest.approx(4.0, rel=0.5)
