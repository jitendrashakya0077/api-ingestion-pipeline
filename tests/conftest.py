import os
import sys

import pytest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(ROOT, "src"))
sys.path.insert(0, ROOT)

from fake_api.server import FakeAPI  # noqa: E402


@pytest.fixture
def api():
    server = FakeAPI().start()
    try:
        yield server
    finally:
        server.stop()


@pytest.fixture
def fast_client():
    """A client with tiny delays, so a retry test does not take a second."""
    from api_ingest.client import ApiClient

    def build(base_url, **kwargs):
        kwargs.setdefault("base_delay", 0.01)
        return ApiClient(base_url, **kwargs)

    return build
