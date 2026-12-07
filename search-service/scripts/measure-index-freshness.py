#!/usr/bin/env python3
import argparse
import csv
import json
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid
from datetime import datetime, timezone
from pathlib import Path


def parse_timestamp(value):
    if not value:
        return datetime.now(timezone.utc)
    parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if parsed.tzinfo is None:
        raise ValueError("--acknowledged-at must include a timezone, for example 2026-12-04T14:00:00Z")
    return parsed.astimezone(timezone.utc)


def main():
    parser = argparse.ArgumentParser(description="Measure time from a committed index update to search visibility")
    parser.add_argument("--url", required=True, help="Search API or architecture-specific Nginx URL")
    parser.add_argument("--query", required=True, help="Use a distinctive term from the newly indexed document")
    parser.add_argument("--expected-book-id", required=True, type=int)
    parser.add_argument("--acknowledged-at", help="UTC/offset timestamp of the upstream datamart commit")
    parser.add_argument("--timeout", type=float, default=120)
    parser.add_argument("--request-timeout", type=float, default=3)
    parser.add_argument("--poll-interval", type=float, default=0.2)
    parser.add_argument("--limit", type=int, default=100)
    parser.add_argument("--author")
    parser.add_argument("--language")
    parser.add_argument("--year", type=int)
    parser.add_argument("--architecture", default="unspecified")
    parser.add_argument("--run-id", default=datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ") + "-" + uuid.uuid4().hex[:8])
    parser.add_argument("--output", default="../benchmarks/results/index-freshness.csv")
    args = parser.parse_args()

    if args.expected_book_id <= 0 or args.timeout <= 0 or args.request_timeout <= 0 or args.poll_interval <= 0:
        parser.error("book ID, timeouts and poll interval must be positive")
    if args.limit < 1 or args.limit > 100:
        parser.error("limit must be between 1 and 100")

    acknowledged_at = parse_timestamp(args.acknowledged_at)
    acknowledged_epoch = acknowledged_at.timestamp()
    started = time.monotonic()
    deadline = started + args.timeout
    query_params = {"q": args.query, "offset": 0, "limit": args.limit}
    if args.author:
        query_params["author"] = args.author
    if args.language:
        query_params["language"] = args.language
    if args.year is not None:
        query_params["year"] = args.year
    url = args.url.rstrip("/") + "/search?" + urllib.parse.urlencode(query_params)

    attempts = 0
    visible_at = None
    last_status = 0
    last_instance_id = ""
    last_worker_id = ""
    last_node_id = ""
    last_error = ""

    while time.monotonic() < deadline:
        attempts += 1
        request_id = f"{args.run_id}-{attempts}"
        request = urllib.request.Request(
            url,
            headers={"Accept": "application/json", "X-Request-ID": request_id},
            method="GET",
        )
        try:
            with urllib.request.urlopen(request, timeout=args.request_timeout) as response:
                last_status = response.status
                last_instance_id = response.headers.get("X-Search-Instance", "")
                last_worker_id = response.headers.get("X-Worker-ID", "")
                last_node_id = response.headers.get("X-Node-ID", "")
                payload = json.loads(response.read().decode("utf-8"))
                found = any(
                    item.get("book_id") == args.expected_book_id
                    for item in payload.get("results", [])
                )
                if found:
                    visible_at = datetime.now(timezone.utc)
                    break
                last_error = "book_not_visible_yet"
        except urllib.error.HTTPError as error:
            last_status = error.code
            last_error = f"http_{error.code}"
        except (TimeoutError, urllib.error.URLError) as error:
            reason = getattr(error, "reason", error)
            last_error = "request_timeout" if "timed out" in str(reason).lower() else "connection_error"
        except (ValueError, json.JSONDecodeError):
            last_error = "invalid_json"
        except Exception as error:
            last_error = type(error).__name__

        remaining = deadline - time.monotonic()
        if remaining > 0:
            time.sleep(min(args.poll_interval, remaining))

    visible_epoch = visible_at.timestamp() if visible_at else None
    freshness_ms = round((visible_epoch - acknowledged_epoch) * 1000, 3) if visible_epoch else ""
    summary = {
        "run_id": args.run_id,
        "architecture": args.architecture,
        "url": args.url,
        "query": args.query,
        "expected_book_id": args.expected_book_id,
        "acknowledged_at_utc": acknowledged_at.isoformat(),
        "visible_at_utc": visible_at.isoformat() if visible_at else "",
        "freshness_ms": freshness_ms,
        "attempts": attempts,
        "last_http_status": last_status,
        "instance_id": last_instance_id,
        "worker_id": last_worker_id,
        "node_id": last_node_id,
        "result": "visible" if visible_at else "timeout",
        "last_error": "" if visible_at else last_error,
    }

    output = Path(args.output)
    output.parent.mkdir(parents=True, exist_ok=True)
    with output.open("a", newline="", encoding="utf-8") as file:
        writer = csv.DictWriter(file, fieldnames=list(summary.keys()))
        if not output.exists() or output.stat().st_size == 0:
            writer.writeheader()
        writer.writerow(summary)

    print(json.dumps(summary, indent=2, ensure_ascii=False))
    print(f"Freshness record: {output}")
    raise SystemExit(0 if visible_at else 2)


if __name__ == "__main__":
    main()
