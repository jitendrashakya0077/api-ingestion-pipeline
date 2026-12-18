"""Command line entry points: serve the fake API, run the ingestion job."""

import argparse
import json
import os
import sys

from .client import ApiClient, IngestionError, RetryExhausted
from .job import ingest
from .ratelimit import TokenBucket
from .state import CheckpointStore


def cmd_ingest(args):
    store = CheckpointStore(os.path.join(args.state_dir, "checkpoint.json"))
    limiter = TokenBucket(args.rate) if args.rate else None
    client = ApiClient(
        args.base_url,
        max_attempts=args.max_attempts,
        base_delay=args.base_delay,
        limiter=limiter,
    )
    try:
        report = ingest(
            client,
            store,
            args.out_dir,
            page_size=args.page_size,
            incremental=args.incremental,
        )
    except RetryExhausted as exc:
        print(f"stopped, checkpoint left at the failed page: {exc}", file=sys.stderr)
        return 2
    except IngestionError as exc:
        print(f"failed, not retryable: {exc}", file=sys.stderr)
        return 1
    print(json.dumps(report, indent=2, sort_keys=True))
    return 0


def cmd_serve(args):
    from fake_api.server import FakeAPI

    api = FakeAPI(
        faults=json.loads(args.faults) if args.faults else None,
        add_fields=args.add_field or None,
        drop_fields=args.drop_field or None,
    ).start()
    print(f"fake API on {api.base_url}/v1/orders  (Ctrl-C to stop)")
    try:
        while True:
            pass
    except KeyboardInterrupt:
        api.stop()
    return 0


def build_parser():
    parser = argparse.ArgumentParser(prog="api_ingest")
    sub = parser.add_subparsers(dest="command", required=True)

    ingest_parser = sub.add_parser("ingest", help="run one ingestion pass")
    ingest_parser.add_argument("--base-url", required=True)
    ingest_parser.add_argument("--state-dir", default="state")
    ingest_parser.add_argument("--out-dir", default="data")
    ingest_parser.add_argument("--page-size", type=int, default=10)
    ingest_parser.add_argument("--max-attempts", type=int, default=4)
    ingest_parser.add_argument("--base-delay", type=float, default=0.25)
    ingest_parser.add_argument("--rate", type=float, default=5.0, help="requests per second; 0 disables")
    ingest_parser.add_argument("--incremental", action="store_true", help="start a new pass from the high watermark")
    ingest_parser.set_defaults(func=cmd_ingest)

    serve = sub.add_parser("serve", help="run the fake API")
    serve.add_argument("--faults", default=None, help='JSON list, e.g. \'[{"page": 2, "status": 500, "times": 99}]\'')
    serve.add_argument("--add-field", action="append")
    serve.add_argument("--drop-field", action="append")
    serve.set_defaults(func=cmd_serve)
    return parser


def main(argv=None):
    args = build_parser().parse_args(argv)
    return args.func(args)


if __name__ == "__main__":
    sys.exit(main())
