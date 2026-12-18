"""Checkpoint state, written atomically after every page.

The checkpoint is the difference between a job that resumes and a job that
refetches. It is written after each page, not at the end of the run, so a
failure in the middle leaves the completed pages behind as progress instead of
throwing them away.

The write is a rename, so a crash during the write cannot leave a half-written
file that the next run would read as a checkpoint.
"""

import json
import os
from dataclasses import dataclass, field
from datetime import datetime, timezone


def _now():
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


@dataclass
class Checkpoint:
    resource: str = "orders"
    next_page: int | None = 1
    pages_done: list = field(default_factory=list)
    records_written: int = 0
    quarantined: int = 0
    known_fields: list = field(default_factory=list)
    updated_since: str | None = None
    pass_max_updated_at: str | None = None
    high_watermark: str | None = None
    complete: bool = False
    updated_at: str = ""

    def start_new_pass(self):
        """Begin an incremental pass from the high watermark of the last one."""
        return Checkpoint(
            resource=self.resource,
            next_page=1,
            known_fields=list(self.known_fields),
            updated_since=self.high_watermark,
            high_watermark=self.high_watermark,
        )

    def to_dict(self):
        return {
            "resource": self.resource,
            "next_page": self.next_page,
            "pages_done": list(self.pages_done),
            "records_written": self.records_written,
            "quarantined": self.quarantined,
            "known_fields": list(self.known_fields),
            "updated_since": self.updated_since,
            "pass_max_updated_at": self.pass_max_updated_at,
            "high_watermark": self.high_watermark,
            "complete": self.complete,
            "updated_at": self.updated_at,
        }

    @classmethod
    def from_dict(cls, payload):
        return cls(**{key: payload[key] for key in payload if key in cls.__dataclass_fields__})


class CheckpointStore:
    def __init__(self, path):
        self.path = path

    def load(self):
        if not os.path.exists(self.path):
            return None
        with open(self.path, encoding="utf-8") as handle:
            return Checkpoint.from_dict(json.load(handle))

    def save(self, checkpoint):
        checkpoint.updated_at = _now()
        os.makedirs(os.path.dirname(os.path.abspath(self.path)), exist_ok=True)
        tmp = f"{self.path}.tmp"
        with open(tmp, "w", encoding="utf-8") as handle:
            json.dump(checkpoint.to_dict(), handle, indent=2, sort_keys=True)
        os.replace(tmp, self.path)
