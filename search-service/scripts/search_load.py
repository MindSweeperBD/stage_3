#!/usr/bin/env python3
import argparse
import concurrent.futures
import csv
import json
import math
import statistics
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path


def percentile(values, percentile_value):
    if not values:
        return 0.0
    ordered = sorted(values)
    position = (len(ordered) - 1) * percentile_value
    lower = math.floor(position)
    upper = math.ceil(position)
    if lower == upper:
        return ordered[lower]
    return ordered[lower] * (upper - position) + ordered[upper] * (position - lower)


def make_url(base_url, args, query):
    parameters = {"q": query, "offset": args.offset, "limit": args.limit}
    if args.author:
        parameters["author"] = args.author
    if args.language:
        parameters["language"] = args.language
    if args.year:
        parameters["year"] = args.year
    return base_url.rstrip("/") + "/search?" + urllib.parse.urlencode(parameters)


def perform_request(url, query, timeout, expected_total):
    request_id = str(uuid.uuid4())
    request = urllib.request.Request(
        url,
        headers={"X-Request-ID": request_id, "Accept": "application/json"},
        method="GET",
    )
    started = time.perf_counter()
    status = 0
    instance_id = ""
    worker_id = ""
    node_id = ""
    error_type = ""
    integrity_error = False
    try:
        with urllib.request.urlopen(request, timeout=timeout) as response:
            status = response.status
            request_id = response.headers.get("X-Request-ID", request_id)
            instance_id = response.headers.get("X-Search-Instance", "")
            worker_id = response.headers.get("X-Worker-ID", "")
            node_id = response.headers.get("X-Node-ID", "")
            payload = json.loads(response.read().decode("utf-8"))
            if expected_total is not None and payload.get("total") != expected_total:
                integrity_error = True
                error_type = "unexpected_total"
    except urllib.error.HTTPError as error:
        status = error.code
        request_id = error.headers.get("X-Request-ID", request_id)
        instance_id = error.headers.get("X-Search-Instance", "")
        worker_id = error.headers.get("X-Worker-ID", "")
        node_id = error.headers.get("X-Node-ID", "")
        error_type = "http_error"
    except (TimeoutError, urllib.error.URLError) as error:
        reason = getattr(error, "reason", error)
        error_type = "timeout" if isinstance(reason, TimeoutError) or "timed out" in str(reason).lower() else "connection_error"
    except (ValueError, json.JSONDecodeError):
        error_type = "invalid_json"
    except Exception as error:
        error_type = type(error).__name__

    elapsed_ms = (time.perf_counter() - started) * 1000.0
    success = status == 200 and not integrity_error and not error_type
    return {
        "request_id": request_id,
        "query": query,
        "status": status,
        "latency_ms": elapsed_ms,
        "success": success,
        "error_type": error_type,
        "instance_id": instance_id,
        "worker_id": worker_id,
        "node_id": node_id,
    }


def worker(base_url, args, stop_at, worker_index):
    results = []
    query_index = worker_index % len(args.queries)
    while time.perf_counter() < stop_at:
        query = args.queries[query_index % len(args.queries)]
        url = make_url(base_url, args, query)
        results.append(perform_request(url, query, args.timeout, args.expected_total))
        query_index += 1
    return results


def main():
    parser = argparse.ArgumentParser(description="Concurrent search-service HTTP load test")
    parser.add_argument("--url", required=True, help="Search-service base URL, e.g. http://127.0.0.1:8080")
    parser.add_argument("--query", action="append", help="Query to include in the workload; repeat for a query set")
    parser.add_argument("--author")
    parser.add_argument("--language")
    parser.add_argument("--year", type=int)
    parser.add_argument("--offset", type=int, default=0)
    parser.add_argument("--limit", type=int, default=20)
    parser.add_argument("--threads", type=int, default=8)
    parser.add_argument("--warmup", type=float, default=10)
    parser.add_argument("--duration", type=float, default=60)
    parser.add_argument("--timeout", type=float, default=3)
    parser.add_argument("--expected-total", type=int)
    parser.add_argument("--architecture", default="unspecified")
    parser.add_argument("--run-id", default=datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ") + "-" + uuid.uuid4().hex[:8])
    parser.add_argument("--output-dir", default="../benchmarks/results")
    args = parser.parse_args()

    if args.threads < 1 or args.warmup < 0 or args.duration <= 0 or args.timeout <= 0:
        parser.error("threads and duration/timeout must be positive; warmup cannot be negative")

    args.queries = args.query or ["adventure island"]
    if any(not query.strip() for query in args.queries):
        parser.error("queries cannot be blank")

    output_dir = Path(args.output_dir)
    output_dir.mkdir(parents=True, exist_ok=True)

    if args.warmup > 0:
        warmup_stop = time.perf_counter() + args.warmup
        with concurrent.futures.ThreadPoolExecutor(max_workers=args.threads) as executor:
            futures = [executor.submit(worker, args.url, args, warmup_stop, index)
                       for index in range(args.threads)]
            for future in concurrent.futures.as_completed(futures):
                future.result()

    start = time.perf_counter()
    stop_at = start + args.duration
    all_results = []
    with concurrent.futures.ThreadPoolExecutor(max_workers=args.threads) as executor:
        futures = [executor.submit(worker, args.url, args, stop_at, index)
                   for index in range(args.threads)]
        for future in concurrent.futures.as_completed(futures):
            all_results.extend(future.result())

    elapsed = time.perf_counter() - start
    latencies = [item["latency_ms"] for item in all_results]
    successful = [item for item in all_results if item["success"]]
    errors = [item for item in all_results if not item["success"]]
    timeout_count = sum(1 for item in errors if item["error_type"] == "timeout")
    backend_counts = Counter(item["instance_id"] or "unknown" for item in successful)

    summary_path = output_dir / f"search-{args.run_id}-summary.csv"
    requests_path = output_dir / f"search-{args.run_id}-requests.csv"
    summary = {
        "run_id": args.run_id,
        "architecture": args.architecture,
        "url": args.url,
        "query_set": json.dumps(args.queries, ensure_ascii=False),
        "threads": args.threads,
        "measurement_seconds": round(elapsed, 3),
        "requests": len(all_results),
        "successful_queries": len(successful),
        "errors": len(errors),
        "error_rate_percent": round(100.0 * len(errors) / len(all_results), 3) if all_results else 0,
        "timeouts": timeout_count,
        "throughput_success_qps": round(len(successful) / elapsed, 3) if elapsed else 0,
        "mean_latency_ms": round(statistics.fmean(latencies), 3) if latencies else 0,
        "p95_latency_ms": round(percentile(latencies, 0.95), 3),
        "max_latency_ms": round(max(latencies, default=0), 3),
        "backend_distribution": json.dumps(backend_counts, sort_keys=True),
    }

    with summary_path.open("w", newline="", encoding="utf-8") as output:
        writer = csv.DictWriter(output, fieldnames=list(summary.keys()))
        writer.writeheader()
        writer.writerow(summary)

    with requests_path.open("w", newline="", encoding="utf-8") as output:
        fields = ["request_id", "query", "status", "latency_ms", "success", "error_type", "instance_id", "worker_id", "node_id"]
        writer = csv.DictWriter(output, fieldnames=fields)
        writer.writeheader()
        writer.writerows(all_results)

    print(json.dumps(summary, indent=2))
    print(f"Summary: {summary_path}")
    print(f"Raw requests: {requests_path}")


if __name__ == "__main__":
    main()
