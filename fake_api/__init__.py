"""A small, deliberately unreliable HTTP API to develop the ingestion job against."""

from .server import FakeAPI, build_records

__all__ = ["FakeAPI", "build_records"]
