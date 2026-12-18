"""The ingestion run: page, validate, write, checkpoint, repeat.

Order of operations inside a page matters. Records are written before the
checkpoint is advanced, so a crash can at worst repeat a page's work; it can
never skip one. A repeat is harmless because each page is written to its own
file, overwritten on rerun.
"""

import json
import os

from .schema import drift, validate
from .state import Checkpoint

DATA_SUBDIR = "orders"


def _write_page(out_dir, page, records):
    directory = os.path.join(out_dir, DATA_SUBDIR)
    os.makedirs(directory, exist_ok=True)
    path = os.path.join(directory, f"page_{page:04d}.jsonl")
    with open(path, "w", encoding="utf-8") as handle:
        for record in records:
            handle.write(json.dumps(record, sort_keys=True) + "\n")
    return path


def _append_quarantine(out_dir, page, bad):
    if not bad:
        return
    os.makedirs(out_dir, exist_ok=True)
    with open(os.path.join(out_dir, "quarantine.jsonl"), "a", encoding="utf-8") as handle:
        for record, reasons in bad:
            handle.write(
                json.dumps({"page": page, "reasons": reasons, "record": record}, sort_keys=True)
                + "\n"
            )


def _write_report(out_dir, report):
    os.makedirs(out_dir, exist_ok=True)
    with open(os.path.join(out_dir, "run_report.json"), "w", encoding="utf-8") as handle:
        json.dump(report, handle, indent=2, sort_keys=True)


def ingest(client, store, out_dir, page_size=10, incremental=False, max_pages=1000):
    """Run one ingestion pass. Returns the report, and writes it to the output dir."""
    checkpoint = store.load() or Checkpoint()

    if checkpoint.complete:
        if not incremental:
            report = {
                "status": "already_complete",
                "pages": [],
                "records_written": 0,
                "quarantined": 0,
                "new_fields": [],
                "missing_fields": [],
                "high_watermark": checkpoint.high_watermark,
            }
            _write_report(out_dir, report)
            return report
        checkpoint = checkpoint.start_new_pass()

    report = {
        "status": "running",
        "pages": [],
        "records_written": 0,
        "quarantined": 0,
        "new_fields": [],
        "missing_fields": [],
        "updated_since": checkpoint.updated_since,
        "high_watermark": checkpoint.high_watermark,
    }
    new_fields, missing_fields = set(), set()
    pages_this_run = 0

    while checkpoint.next_page is not None:
        if pages_this_run >= max_pages:
            report["status"] = "page_limit_reached"
            break

        page = checkpoint.next_page
        params = {"page": page, "per_page": page_size}
        if checkpoint.updated_since:
            params["updated_since"] = checkpoint.updated_since

        payload = client.get_json("/v1/orders", params)
        rows = payload.get("data") or []

        good, bad = [], []
        for record in rows:
            problems = validate(record)
            if problems:
                bad.append((record, problems))
            else:
                good.append(record)
            found_new, found_missing = drift(record.keys(), checkpoint.known_fields)
            new_fields |= found_new
            missing_fields |= found_missing

        # The first page of the first run establishes the shape; later pages and
        # later runs are compared against it.
        if rows:
            observed = set().union(*[set(record) for record in rows])
            checkpoint.known_fields = sorted(set(checkpoint.known_fields) | observed)

        _write_page(out_dir, page, good)
        _append_quarantine(out_dir, page, bad)

        for record in good:
            stamp = record.get("updated_at")
            if stamp and (
                checkpoint.pass_max_updated_at is None or stamp > checkpoint.pass_max_updated_at
            ):
                checkpoint.pass_max_updated_at = stamp

        checkpoint.records_written += len(good)
        checkpoint.quarantined += len(bad)
        checkpoint.pages_done.append(page)
        checkpoint.next_page = payload.get("next_page")
        store.save(checkpoint)

        report["pages"].append(page)
        report["records_written"] += len(good)
        report["quarantined"] += len(bad)
        pages_this_run += 1

    if report["status"] == "running":
        checkpoint.complete = True
        if checkpoint.pass_max_updated_at and (
            checkpoint.high_watermark is None
            or checkpoint.pass_max_updated_at > checkpoint.high_watermark
        ):
            checkpoint.high_watermark = checkpoint.pass_max_updated_at
        store.save(checkpoint)
        report["status"] = "complete"

    report["new_fields"] = sorted(new_fields)
    report["missing_fields"] = sorted(missing_fields)
    report["high_watermark"] = checkpoint.high_watermark
    _write_report(out_dir, report)
    return report
