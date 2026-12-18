# API ingestion pipeline

A resilient REST ingestion job: offset pagination, a token-bucket rate limit,
retries with exponential backoff and jitter, a checkpoint written after every
page so a rerun resumes instead of refetching, and schema drift reported without
killing the run.

It comes with a fake API that serves paginated records and can be told to
throttle, fail, add a field or drop one, so the failure paths are exercised
against real HTTP rather than a mock.

## Run it

```bash
pip install -r requirements.txt -r requirements-dev.txt
make test     # 17 tests, about 7 seconds
make demo     # starts the fake API in-process and runs the job against it
```

The demo injects two 429s and two 500s into the first run, then shows the three
behaviours that matter:

```
fake API on http://127.0.0.1:34671

run 1 (two 429s and two 500s injected):
{
  "high_watermark": "2026-12-18T09:47:00Z",
  "missing_fields": [],
  "new_fields": [],
  "pages": [1, 2, 3, 4, 5],
  "quarantined": 0,
  "records_written": 47,
  "status": "complete",
  "updated_since": null
}
http attempts: 9, retries: 4

checkpoint: complete=True pages=[1, 2, 3, 4, 5] high_watermark=2026-12-18T09:47:00Z
records on disk: 47

run 2 (no new data): status=already_complete, new http requests=0

run 3 (page 2 always 500): stopped as designed -> HTTP 500 after 4 attempts
checkpoint after the failure: next_page=2 pages_done=[1]
```

Five pages, nine HTTP attempts, four of them retries, 47 records. The second run
makes no requests at all. The third run stops with the checkpoint still pointing
at the page that failed, and page 1's ten records stay on disk.

## The design, and why

**Retry what is worth retrying.** 429, 500, 502, 503, 504, a timeout and a
dropped connection are retried. 400, 401, 403, 404 and 422 are not: retrying a
404 five times does not make the resource exist, it just delays the error and
burns the rate limit. There is a test for exactly that.

**Backoff is exponential with jitter, and `Retry-After` wins.** The delay
doubles up to a ceiling, and the jitter keeps two clients that failed together
from retrying together. When the server sends `Retry-After`, that value is used
instead of my arithmetic, because the server knows when it will be ready and I do
not.

**The rate limit is a token bucket with an injected clock.** A bucket allows a
burst up to its capacity and then paces at a fixed rate. The clock is a
constructor argument, not a call to `time.monotonic` buried inside, so the rate
limit is tested exactly rather than by sleeping and hoping. Ten acquisitions at
five per second advance a fake clock by exactly one second.

**The checkpoint is written after every page, and after the records.** Records
first, then the checkpoint. A crash can therefore repeat a page's work; it can
never skip a page. Each page is written to its own file, overwritten on rerun, so
repeating a page is harmless. The checkpoint write is a rename, so a crash during
the write cannot leave a half-written file that the next run reads as state.

**A page that will not succeed stops the run and keeps the progress.** The job
does not swallow a `RetryExhausted` and it does not advance past the failure. The
checkpoint still points at the failed page, so the next run starts there. That is
the difference between a job that recovers and a job that has to be replayed from
the beginning.

**Two kinds of bad data, handled differently.** A record that violates the
contract (a required field missing, a non-numeric amount) is quarantined with its
reason: it is not usable, and dropping it silently would hide a source problem. A
record whose *shape* changed (a field appeared, a field disappeared) is still
usable, so drift is reported and the run continues. Failing the job because a
vendor added a column makes the pipeline the reason nobody gets data.

**An incremental pass starts from the high watermark.** When a completed run is
asked to poll again, it begins a new pass with `updated_since` set to the newest
`updated_at` it has seen, so it fetches the new records instead of all of them.

## What is deliberately imperfect

- **The high watermark trusts the source's `updated_at`, with no lookback
  window.** A record written with a clock behind the watermark, or updated
  between the read and the checkpoint, is missed. The fix is a lookback: re-read
  the last N minutes each pass and deduplicate on write. That costs a little
  refetching and removes a whole class of silent gaps. It is the first thing I
  would change.
- **No deduplication on write.** Page files are overwritten by page number, which
  protects the normal rerun. It does not protect against a changed `page_size`
  between runs, which would leave stale files behind, or against a source that
  reorders records between pages. A table with a merge on the natural key is the
  real answer.
- **The quarantine file appends across runs.** Rerunning a page that failed
  appends its bad records again, so the quarantine count is per attempt, not per
  record.
- **The checkpoint is a local file with no lock.** Two runs at once would race.
  A production job takes a lease in the database before it starts.
- **Offset pagination only.** If the source reorders records while you page
  through them, you can skip one and see another twice. Cursor pagination, or a
  stable sort plus an overlap, is what fixes that.
- **Requests are sequential.** Concurrency would be faster and would make the
  checkpoint semantics considerably harder; I chose the boring version on
  purpose.
- **The rate limiter is per-process.** Ten workers means ten times the rate the
  server sees.

## What a real deployment adds

The API token in a secret manager, never in the repo. A scheduler (Airflow,
Prefect, a cron with an alarm) rather than a person running the CLI. Metrics on
retry rate, page latency, quarantine rate and watermark lag, with an alert on
the last one, because a job that quietly stops finding new records looks
identical to a job with nothing to do. A lock so two runs cannot overlap. A
table sink with a merge instead of files on disk.

## Tests

17 tests, and the ones worth reading:

| test | what it proves |
| --- | --- |
| `test_a_429_is_retried_and_honours_retry_after` | a throttle is retried, the header is obeyed, the attempt count is what it should be |
| `test_a_404_is_not_retried` | a permanent error fails immediately, after one attempt |
| `test_a_persistent_500_exhausts_its_attempts` | a dead page stops after the configured attempts |
| `test_a_failing_page_leaves_the_checkpoint_at_that_page` | progress before the failure is kept, the checkpoint does not move |
| `test_rerun_resumes_instead_of_refetching` | the rerun asks for pages 2-5 only, and the 47 records are unique |
| `test_a_completed_run_does_not_refetch` | a finished job makes zero requests |
| `test_schema_drift_is_reported_not_fatal` | a new field and a dropped field are both reported, and all 47 records still land |
| `test_an_invalid_record_is_quarantined_with_a_reason` | one bad record is set aside with `null_amount`, the other 46 are written |
| `test_an_incremental_pass_fetches_only_new_records` | a poll after the first pass fetches 3 new records, not 50 |
| `test_requests_beyond_capacity_wait_for_the_rate` | the token bucket, exactly, on a fake clock |

## Layout

```
src/api_ingest/
  client.py     retries, backoff, jitter, Retry-After, what not to retry
  ratelimit.py  token bucket with an injected clock
  state.py      checkpoint model and atomic store
  schema.py     record validation and drift detection
  job.py        the run: page, validate, write, checkpoint, repeat
  cli.py        ingest / serve
fake_api/       paginated fake API with injectable faults and drift
scripts/demo.py end-to-end demo, no background server
tests/          17 tests against a real HTTP server
docs/INTERVIEW_WALKTHROUGH.md
```

MIT licensed.
