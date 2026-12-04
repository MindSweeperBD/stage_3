#!/usr/bin/env python3
import argparse
import json
import urllib.error
import urllib.parse
import urllib.request


def search(base_url, query, author, language, year, offset, limit, timeout):
    parameters = {"q": query, "offset": offset, "limit": limit}
    if author:
        parameters["author"] = author
    if language:
        parameters["language"] = language
    if year:
        parameters["year"] = year
    url = base_url.rstrip("/") + "/search?" + urllib.parse.urlencode(parameters)
    request = urllib.request.Request(url, headers={"Accept": "application/json"})
    with urllib.request.urlopen(request, timeout=timeout) as response:
        return json.loads(response.read().decode("utf-8"))


def main():
    parser = argparse.ArgumentParser(description="Check result equivalence between local and Hazelcast search APIs")
    parser.add_argument("--local-url", required=True)
    parser.add_argument("--distributed-url", required=True)
    parser.add_argument("--query", action="append", required=True, help="Repeat for a query set")
    parser.add_argument("--author")
    parser.add_argument("--language")
    parser.add_argument("--year", type=int)
    parser.add_argument("--offset", type=int, default=0)
    parser.add_argument("--limit", type=int, default=100)
    parser.add_argument("--timeout", type=float, default=5)
    parser.add_argument("--output", default="benchmarks/results/equivalence-results.json")
    args = parser.parse_args()

    reports = []
    failed = False
    for query in args.query:
        local = search(args.local_url, query, args.author, args.language, args.year,
                       args.offset, args.limit, args.timeout)
        distributed = search(args.distributed_url, query, args.author, args.language, args.year,
                             args.offset, args.limit, args.timeout)
        equal = local == distributed
        failed = failed or not equal
        reports.append({"query": query, "equivalent": equal,
                        "local_total": local.get("total"),
                        "distributed_total": distributed.get("total")})
        print(f"{'PASS' if equal else 'FAIL'} query={query!r} local={local.get('total')} distributed={distributed.get('total')}")
        if not equal:
            print("Local:", json.dumps(local, ensure_ascii=False))
            print("Distributed:", json.dumps(distributed, ensure_ascii=False))

    report = {"local_url": args.local_url, "distributed_url": args.distributed_url,
              "all_equivalent": not failed, "queries": reports}
    from pathlib import Path
    output = Path(args.output)
    output.parent.mkdir(parents=True, exist_ok=True)
    output.write_text(json.dumps(report, indent=2, ensure_ascii=False), encoding="utf-8")
    print(f"Report: {output}")
    raise SystemExit(1 if failed else 0)


if __name__ == "__main__":
    main()
