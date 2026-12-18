"""Demo: run the ingestion job against the fake API, with faults switched on.

Starts the API in-process, so there is no background server to manage and no
port to guess.
"""

import json
import os
import sys
import tempfile

sys.path.insert(0, os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "src"))
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from api_ingest.client import ApiClient, RetryExhausted  # noqa: E402
from api_ingest.job import ingest  # noqa: E402
from api_ingest.ratelimit import TokenBucket  # noqa: E402
from api_ingest.state import CheckpointStore  # noqa: E402
from fake_api.server import FakeAPI  # noqa: E402

work = tempfile.mkdtemp(prefix="api-ingest-demo-")
state_dir = os.path.join(work, "state")
out_dir = os.path.join(work, "data")

api = FakeAPI(
    faults=[
        {"page": None, "status": 429, "times": 2, "retry_after": "0"},
        {"page": 3, "status": 500, "times": 2},
    ]
).start()
print(f"fake API on {api.base_url}")

store = CheckpointStore(os.path.join(state_dir, "checkpoint.json"))
client = ApiClient(api.base_url, base_delay=0.05, limiter=TokenBucket(20))
report = ingest(client, store, out_dir, page_size=10)
print("\nrun 1 (two 429s and two 500s injected):")
print(json.dumps(report, indent=2, sort_keys=True))
print(f"http attempts: {client.attempts}, retries: {client.retries}")

checkpoint = store.load()
print(f"\ncheckpoint: complete={checkpoint.complete} pages={checkpoint.pages_done} "
      f"high_watermark={checkpoint.high_watermark}")

written = sum(
    len(open(os.path.join(out_dir, "orders", name), encoding="utf-8").readlines())
    for name in sorted(os.listdir(os.path.join(out_dir, "orders")))
)
print(f"records on disk: {written}")

# A second run with no new data must not refetch anything.
before = api.request_count
again = ingest(client, store, out_dir, page_size=10)
print(f"\nrun 2 (no new data): status={again['status']}, new http requests={api.request_count - before}")

# A page that never succeeds leaves the checkpoint at that page.
failing = FakeAPI(faults=[{"page": 2, "status": 500, "times": 99}]).start()
fail_store = CheckpointStore(os.path.join(work, "state2", "checkpoint.json"))
fail_client = ApiClient(failing.base_url, base_delay=0.01)
try:
    ingest(fail_client, fail_store, os.path.join(work, "data2"), page_size=10)
except RetryExhausted as exc:
    print(f"\nrun 3 (page 2 always 500): stopped as designed -> {exc}")
print(f"checkpoint after the failure: next_page={fail_store.load().next_page} "
      f"pages_done={fail_store.load().pages_done}")

api.stop()
failing.stop()
print(f"\nartifacts under {work}")
