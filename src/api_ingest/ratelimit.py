"""A token bucket, with the clock injected.

The clock is a parameter rather than `time.monotonic` called inside, so the rate
limit can be tested exactly instead of by sleeping and hoping.
"""

import time


class TokenBucket:
    def __init__(self, rate_per_second, capacity=None, clock=time.monotonic, sleep=time.sleep):
        if rate_per_second <= 0:
            raise ValueError("rate must be positive")
        self.rate = float(rate_per_second)
        self.capacity = float(capacity if capacity is not None else rate_per_second)
        self._clock = clock
        self._sleep = sleep
        self._tokens = self.capacity
        self._last = self._clock()

    def _refill(self, now):
        elapsed = max(0.0, now - self._last)
        self._tokens = min(self.capacity, self._tokens + elapsed * self.rate)
        self._last = now

    def acquire(self, tokens=1):
        while True:
            now = self._clock()
            self._refill(now)
            if self._tokens >= tokens:
                self._tokens -= tokens
                return
            self._sleep((tokens - self._tokens) / self.rate)
