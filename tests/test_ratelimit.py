"""The token bucket, tested with an injected clock so the timing is exact."""

import pytest

from api_ingest.ratelimit import TokenBucket


class FakeClock:
    def __init__(self):
        self.now = 0.0

    def __call__(self):
        return self.now

    def sleep(self, seconds):
        self.now += seconds


def test_burst_up_to_capacity_is_immediate():
    clock = FakeClock()
    bucket = TokenBucket(rate_per_second=5, clock=clock, sleep=clock.sleep)
    for _ in range(5):
        bucket.acquire()
    assert clock.now == 0.0


def test_requests_beyond_capacity_wait_for_the_rate():
    clock = FakeClock()
    bucket = TokenBucket(rate_per_second=5, clock=clock, sleep=clock.sleep)
    for _ in range(10):
        bucket.acquire()
    # Five came out of the burst, five more at 5 per second.
    assert clock.now == pytest.approx(1.0, abs=1e-9)


def test_tokens_refill_over_time():
    clock = FakeClock()
    bucket = TokenBucket(rate_per_second=2, capacity=2, clock=clock, sleep=clock.sleep)
    bucket.acquire()
    bucket.acquire()
    clock.now += 1.0  # two tokens accrue
    bucket.acquire()
    bucket.acquire()
    assert clock.now == pytest.approx(1.0)


def test_a_rate_of_zero_is_rejected():
    with pytest.raises(ValueError):
        TokenBucket(rate_per_second=0)
