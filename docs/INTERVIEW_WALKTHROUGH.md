# Interview walkthrough

Notes for defending this repo. Each section has the question you will actually
be asked, the answer to give, and the trap to avoid.

---

## 1. "Walk me through what the job does."

**The answer.** It reads a checkpoint, then pages through a paginated endpoint.
For each page it validates the records, writes the good ones to a file for that
page, sends the bad ones to a quarantine file with the reason, checks the record
shape against the shape the last run established, and only then advances the
checkpoint. When the last page comes back with no next page, it marks the pass
complete and records the newest `updated_at` as the high watermark.

**The trap.** Saying "it fetches data and saves it". The order of those steps is
the design: records before checkpoint, every time.

---

## 2. "Why write the checkpoint after every page instead of at the end?"

**The answer.** Because a run that fails at page 40 of 50 should not throw away
39 pages. Writing after each page turns a failure into partial progress. And
because records are written before the checkpoint, a crash between the two
repeats a page rather than skipping one, which is the failure I would rather
have. Repeating is cheap here because each page has its own file and overwrites
on rerun; skipping would be silent and permanent.

**The trap.** Claiming exactly-once. It is at-least-once with idempotent page
writes, and a changed page size between runs can leave stale files behind. The
README says so.

---

## 3. "Which errors do you retry?"

**The answer.** 429, 500, 502, 503, 504, timeouts and dropped connections. Not
400, 401, 403, 404 or 422. Retrying a 404 is not resilience, it is a delayed
error plus a wasted request against a rate limit. There is a test that asserts a
404 fails after exactly one attempt.

**The trap.** Saying "retry everything three times". It sounds careful and it is
wrong, and an interviewer who has been paged at 3am will know.

---

## 4. "How do you back off?"

**The answer.** Exponentially, with jitter, capped at a ceiling. Jitter matters
because clients that failed together retry together, so without it you build a
thundering herd against a service that is already struggling. And if the server
sends `Retry-After`, that wins over my arithmetic, because the server knows when
it will be ready.

**The trap.** Forgetting `Retry-After`. It is the one case where the correct
delay is told to you, and ignoring it is the fastest way to get throttled
harder.

---

## 5. "How is the rate limit enforced?"

**The answer.** A token bucket: a burst up to capacity, then a steady refill at
the configured rate. The clock is injected, so the limit is tested exactly: ten
acquisitions at five per second advance a fake clock by one second. It is
per-process, so ten workers means ten times the rate the server sees, and I say
that in the README.

**The trap.** Testing a rate limit by sleeping and measuring elapsed time. That
test passes on a fast machine and flakes in CI.

---

## 6. "What happens when the source changes shape?"

**The answer.** Two different things, because there are two different problems. A
record that breaks the contract (a missing required field, a non-numeric amount)
is quarantined with the reason, so the problem is visible rather than averaged
away. A record that merely changed shape (a field appeared, a field disappeared)
is still usable, so the run records the drift and continues. Failing the run
because a vendor added a column would make my pipeline the reason nobody gets
data.

**The trap.** Saying you would "just alert". Alerting and continuing are not
alternatives; you do both, and you keep the data either way.

---

## 7. "What is the worst bug you could ship here?"

**The answer.** A silent gap in the data. The high watermark is the source's
`updated_at`, and there is no lookback window, so a record written with a clock
behind the watermark, or updated between my read and my checkpoint, is missed and
nothing complains. That is why the README names it as the first thing I would
change: re-read the last N minutes each pass and deduplicate on write, which
costs a little refetching and closes the hole. This is the failure mode I would
monitor for, because it looks exactly like a quiet day.

**The trap.** Naming a crash as the worst bug. Crashes are loud and this job
already recovers from them. Silent wrongness is the one that costs you trust.

---

## 8. "What would you change at ten times the volume?"

**The answer.** Make the requests concurrent with a bounded pool, which means the
checkpoint moves from "after each page" to "after each contiguous run of
completed pages", and that is the interesting part of the change. Move the sink
from files to a table with a merge on the natural key. Move the rate limit into
something shared, or shard the work by key so each worker has its own budget.
And replace offset pagination with cursors if the source offers them.

**The trap.** Saying "add more workers" without saying what happens to the
checkpoint, which is the actual engineering.

---

## 9. "Why does the fake API exist instead of mocks?"

**The answer.** Because the things worth testing here are status codes, headers
and partial responses, and those are exactly what a mock lets you lie about. The
fake API is a real HTTP server on a real port that returns a real 429 with a real
`Retry-After`, so the client is tested against the thing it will actually meet.
It also gives a reader a way to reproduce a failure in one command.

**The trap.** Treating the fake API as the product. It is scaffolding, and the
README says it is there to be broken.
