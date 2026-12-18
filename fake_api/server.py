"""A fake paginated API, with faults and schema drift you can switch on.

It is a real HTTP server on a real port, not a mock, because the thing being
tested is what the client does with status codes, headers and partial data.

Faults are rules consumed in order:
    {"page": None, "status": 429, "times": 2, "retry_after": "0"}
    {"page": 2, "status": 500, "times": 99}

Drift is expressed the way it happens in the world: a field appears, a field
goes away, and nobody tells you.
"""

import json
import threading
from datetime import datetime, timedelta
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlparse

BASE_TIME = datetime(2026, 12, 18, 9, 0, 0)


def build_records(count=47):
    """Deterministic synthetic orders."""
    records = []
    for i in range(1, count + 1):
        records.append(
            {
                "order_id": f"ord-{i:04d}",
                "customer_id": f"cus-{(i % 17) + 1:03d}",
                "amount": round(10.0 + i * 1.5, 2),
                "currency": "INR",
                "updated_at": (BASE_TIME + timedelta(minutes=i)).strftime("%Y-%m-%dT%H:%M:%SZ"),
            }
        )
    return records


class FakeAPI:
    def __init__(self, records=None, page_size_cap=25, faults=None, add_fields=None, drop_fields=None):
        self.records = list(records if records is not None else build_records())
        self.page_size_cap = page_size_cap
        self.faults = [dict(rule) for rule in (faults or [])]
        self.add_fields = list(add_fields or [])
        self.drop_fields = list(drop_fields or [])
        self.requests = []  # (page, updated_since) per request that reached the data
        self.request_count = 0
        self._server = None
        self._thread = None

    # -- lifecycle ---------------------------------------------------------
    def start(self):
        api = self

        class Handler(BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def log_message(self, *args):  # silence the default access log
                pass

            def do_GET(self):
                api.request_count += 1
                parsed = urlparse(self.path)
                query = parse_qs(parsed.query)
                if parsed.path != "/v1/orders":
                    body = json.dumps({"error": "not found"}).encode()
                    self.send_response(404)
                    self.send_header("Content-Type", "application/json")
                    self.send_header("Content-Length", str(len(body)))
                    self.end_headers()
                    self.wfile.write(body)
                    return
                page = int(query.get("page", ["1"])[0])
                per_page = int(query.get("per_page", ["10"])[0])
                updated_since = query.get("updated_since", [None])[0]

                fault = api._take_fault(page)
                if fault is not None:
                    status = int(fault["status"])
                    body = json.dumps({"error": f"injected {status}"}).encode()
                    self.send_response(status)
                    self.send_header("Content-Type", "application/json")
                    self.send_header("Content-Length", str(len(body)))
                    if "retry_after" in fault:
                        self.send_header("Retry-After", str(fault["retry_after"]))
                    self.end_headers()
                    self.wfile.write(body)
                    return

                api.requests.append((page, updated_since))
                payload = api._page(page, per_page, updated_since)
                body = json.dumps(payload).encode()
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

        self._server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self._thread = threading.Thread(target=self._server.serve_forever, daemon=True)
        self._thread.start()
        return self

    def stop(self):
        if self._server is not None:
            self._server.shutdown()
            self._server.server_close()
            self._server = None

    @property
    def base_url(self):
        host, port = self._server.server_address
        return f"http://{host}:{port}"

    # -- data --------------------------------------------------------------
    def _take_fault(self, page):
        for rule in self.faults:
            if rule.get("times", 1) <= 0:
                continue
            if rule.get("page") is not None and rule["page"] != page:
                continue
            rule["times"] = rule.get("times", 1) - 1
            return rule
        return None

    def _shaped(self, record):
        shaped = dict(record)
        for field in self.drop_fields:
            shaped.pop(field, None)
        for field in self.add_fields:
            shaped[field] = "gold"
        return shaped

    def _page(self, page, per_page, updated_since):
        per_page = max(1, min(per_page, self.page_size_cap))
        rows = [self._shaped(r) for r in self.records]
        if updated_since:
            rows = [r for r in rows if r["updated_at"] > updated_since]
        start = (page - 1) * per_page
        window = rows[start : start + per_page]
        next_page = page + 1 if start + per_page < len(rows) else None
        return {"data": window, "next_page": next_page, "total": len(rows), "page": page}
