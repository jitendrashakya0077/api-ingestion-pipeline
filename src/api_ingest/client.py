"""HTTP client: retries, exponential backoff with jitter, Retry-After, rate limit.

What it retries and what it does not is the whole design:

  429, 500, 502, 503, 504, a timeout, a dropped connection  -> retry
  400, 401, 403, 404, 422                                    -> fail at once

Retrying a 404 five times does not make the resource exist; it just delays the
error and burns the rate limit.
"""

import random
import time

import requests


class IngestionError(RuntimeError):
    """A failure the client will not retry."""


class RetryExhausted(RuntimeError):
    """The client ran out of attempts."""


RETRYABLE_STATUS = {429, 500, 502, 503, 504}


class ApiClient:
    def __init__(
        self,
        base_url,
        max_attempts=4,
        base_delay=0.25,
        max_delay=8.0,
        timeout=5.0,
        session=None,
        limiter=None,
        sleep=time.sleep,
        rng=None,
    ):
        self.base_url = base_url.rstrip("/")
        self.max_attempts = max_attempts
        self.base_delay = base_delay
        self.max_delay = max_delay
        self.timeout = timeout
        self.session = session or requests.Session()
        self.limiter = limiter
        self.sleep = sleep
        self.rng = rng or random.Random(0)
        self.attempts = 0
        self.retries = 0

    def _backoff(self, attempt):
        """Exponential with jitter: two clients that failed together must not
        retry together."""
        raw = min(self.max_delay, self.base_delay * (2 ** (attempt - 1)))
        return raw * (0.5 + self.rng.random() / 2)

    def get_json(self, path, params=None):
        url = f"{self.base_url}{path}"
        last_error = "no attempt made"
        for attempt in range(1, self.max_attempts + 1):
            if self.limiter is not None:
                self.limiter.acquire()
            self.attempts += 1
            delay = self._backoff(attempt)
            try:
                response = self.session.get(url, params=params, timeout=self.timeout)
            except requests.RequestException as exc:
                last_error = f"connection error: {exc.__class__.__name__}"
            else:
                if response.status_code == 200:
                    return response.json()
                if response.status_code in RETRYABLE_STATUS:
                    last_error = f"HTTP {response.status_code}"
                    retry_after = response.headers.get("Retry-After")
                    if retry_after is not None:
                        try:
                            delay = max(0.0, float(retry_after))
                        except ValueError:
                            pass  # an HTTP-date we do not parse; fall back to backoff
                else:
                    raise IngestionError(
                        f"HTTP {response.status_code} for {url}: {response.text[:200]}"
                    )
            if attempt == self.max_attempts:
                break
            self.retries += 1
            self.sleep(delay)
        raise RetryExhausted(f"{last_error} after {self.max_attempts} attempts for {url}")
