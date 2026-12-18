"""End-to-end ingestion tests against the fake API."""

import json
import os

import pytest

from api_ingest.client import RetryExhausted
from api_ingest.job import ingest
from api_ingest.state import Checkpoint, CheckpointStore


def store_for(tmp_path):
    return CheckpointStore(str(tmp_path / "state" / "checkpoint.json"))


def read_records(out_dir):
    directory = os.path.join(out_dir, "orders")
    if not os.path.isdir(directory):
        return []
    records = []
    for name in sorted(os.listdir(directory)):
        with open(os.path.join(directory, name), encoding="utf-8") as handle:
            records.extend(json.loads(line) for line in handle if line.strip())
    return records


def test_full_run_paginates_and_writes_every_record(api, fast_client, tmp_path):
    client = fast_client(api.base_url)
    report = ingest(client, store_for(tmp_path), str(tmp_path / "out"), page_size=10)

    assert report["status"] == "complete"
    assert report["pages"] == [1, 2, 3, 4, 5]
    assert report["records_written"] == 47
    assert report["quarantined"] == 0
    assert len({r["order_id"] for r in read_records(str(tmp_path / "out"))}) == 47
    assert [page for page, _ in api.requests] == [1, 2, 3, 4, 5]


def test_throttling_is_retried_without_losing_records(api, fast_client, tmp_path):
    api.faults = [{"page": None, "status": 429, "times": 2, "retry_after": "0"}]
    client = fast_client(api.base_url)
    report = ingest(client, store_for(tmp_path), str(tmp_path / "out"), page_size=10)

    assert report["records_written"] == 47
    assert client.retries == 2
    assert len({r["order_id"] for r in read_records(str(tmp_path / "out"))}) == 47


def test_a_failing_page_leaves_the_checkpoint_at_that_page(api, fast_client, tmp_path):
    api.faults = [{"page": 2, "status": 500, "times": 99}]
    store = store_for(tmp_path)
    client = fast_client(api.base_url, max_attempts=3)

    with pytest.raises(RetryExhausted):
        ingest(client, store, str(tmp_path / "out"), page_size=10)

    checkpoint = store.load()
    assert checkpoint.next_page == 2
    assert checkpoint.pages_done == [1]
    assert checkpoint.complete is False
    assert len(read_records(str(tmp_path / "out"))) == 10, "page 1's records are kept"


def test_rerun_resumes_instead_of_refetching(api, fast_client, tmp_path):
    api.faults = [{"page": 2, "status": 500, "times": 99}]
    store = store_for(tmp_path)
    out_dir = str(tmp_path / "out")
    client = fast_client(api.base_url, max_attempts=2)

    with pytest.raises(RetryExhausted):
        ingest(client, store, out_dir, page_size=10)

    api.faults.clear()
    api.requests.clear()
    report = ingest(client, store, out_dir, page_size=10)

    assert report["status"] == "complete"
    assert [page for page, _ in api.requests] == [2, 3, 4, 5], "page 1 must not be fetched twice"
    records = read_records(out_dir)
    assert len(records) == 47
    assert len({r["order_id"] for r in records}) == 47


def test_a_completed_run_does_not_refetch(api, fast_client, tmp_path):
    store = store_for(tmp_path)
    out_dir = str(tmp_path / "out")
    client = fast_client(api.base_url)
    ingest(client, store, out_dir, page_size=10)

    before = api.request_count
    report = ingest(client, store, out_dir, page_size=10)

    assert report["status"] == "already_complete"
    assert api.request_count == before


def test_schema_drift_is_reported_not_fatal(api, fast_client, tmp_path):
    store = store_for(tmp_path)
    # The baseline a previous run would have left behind.
    store.save(Checkpoint(known_fields=["order_id", "customer_id", "amount", "currency", "updated_at"]))
    api.add_fields = ["loyalty_tier"]
    api.drop_fields = ["currency"]

    report = ingest(fast_client(api.base_url), store, str(tmp_path / "out"), page_size=10)

    assert report["status"] == "complete"
    assert report["new_fields"] == ["loyalty_tier"]
    assert report["missing_fields"] == ["currency"]
    assert report["records_written"] == 47, "drift is reported, not fatal"
    assert all("loyalty_tier" in r for r in read_records(str(tmp_path / "out")))


def test_an_invalid_record_is_quarantined_with_a_reason(api, fast_client, tmp_path):
    api.records[3]["amount"] = None
    out_dir = str(tmp_path / "out")
    report = ingest(fast_client(api.base_url), store_for(tmp_path), out_dir, page_size=10)

    assert report["records_written"] == 46
    assert report["quarantined"] == 1
    with open(os.path.join(out_dir, "quarantine.jsonl"), encoding="utf-8") as handle:
        quarantined = [json.loads(line) for line in handle]
    assert quarantined[0]["reasons"] == ["null_amount"]
    assert quarantined[0]["record"]["order_id"] == "ord-0004"


def test_an_incremental_pass_fetches_only_new_records(api, fast_client, tmp_path):
    store = store_for(tmp_path)
    out_dir = str(tmp_path / "out")
    client = fast_client(api.base_url)
    first = ingest(client, store, out_dir, page_size=10)
    assert first["records_written"] == 47

    from datetime import timedelta

    from fake_api.server import BASE_TIME

    for offset in (100, 101, 102):
        api.records.append(
            {
                "order_id": f"ord-9{offset}",
                "customer_id": "cus-999",
                "amount": 5.0,
                "currency": "INR",
                "updated_at": (BASE_TIME + timedelta(minutes=offset)).strftime("%Y-%m-%dT%H:%M:%SZ"),
            }
        )

    second = ingest(client, store, out_dir, page_size=10, incremental=True)

    assert second["status"] == "complete"
    assert second["records_written"] == 3
    assert second["updated_since"] == first["high_watermark"]
