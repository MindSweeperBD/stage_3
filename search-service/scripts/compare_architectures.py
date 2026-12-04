#!/usr/bin/env python3
import argparse
import json
import re
import urllib.parse
import urllib.request
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]
DEPLOY = ROOT / "deploy"
RESULTS = ROOT / "benchmarks" / "results"


def read_env(path):
    if not path.exists():
        raise FileNotFoundError(f"Configuration file not found: {path}")

    config = {}

    with open(path, encoding="utf-8") as file:
        for line in file:
            line = line.strip()

            if not line or line.startswith("#") or "=" not in line:
                continue

            key, value = line.split("=", 1)
            config[key.strip()] = value.strip().strip('"').strip("'")

    return config


def get_url(architecture):
    config_dir = DEPLOY / f"architecture-{architecture}"

    node_a = read_env(config_dir / f"search-node-a.env.example")
    node_b = read_env(config_dir / f"search-node-b.env.example")

    expected = "local" if architecture == "a" else "hazelcast"

    if node_a.get("SEARCH_ARCHITECTURE") != expected:
        raise ValueError(f"Invalid architecture in {config_dir}")

    if node_b.get("SEARCH_ARCHITECTURE") != expected:
        raise ValueError(f"Invalid architecture in {config_dir}")

    template = DEPLOY / "nginx" / f"search-upstream-{architecture}.conf.ctmpl"

    if not template.exists():
        raise FileNotFoundError(f"Nginx template not found: {template}")

    content = template.read_text(encoding="utf-8")
    match = re.search(r"\blisten\s+(\d+)\s*;", content)

    if not match:
        raise ValueError(f"Nginx listen port not found in {template}")

    port = int(match.group(1))

    return f"http://localhost:{port}"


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
    parser = argparse.ArgumentParser(
        description="Check result equivalence between local and Hazelcast search APIs"
    )
    parser.add_argument("--query", action="append", default=None)
    parser.add_argument("--author")
    parser.add_argument("--language")
    parser.add_argument("--year", type=int)
    parser.add_argument("--offset", type=int, default=0)
    parser.add_argument("--limit", type=int, default=100)
    parser.add_argument("--timeout", type=float, default=5)
    args = parser.parse_args()

    queries = args.query or ["adventure", "mystery", "romance"]

    local_url = get_url("a")
    distributed_url = get_url("b")

    print(f"Architecture A: {local_url}")
    print(f"Architecture B: {distributed_url}")

    reports = []
    failed = False

    for query in queries:
        local = search(
            local_url, query, args.author, args.language, args.year,
            args.offset, args.limit, args.timeout
        )

        distributed = search(
            distributed_url, query, args.author, args.language, args.year,
            args.offset, args.limit, args.timeout
        )

        equal = local == distributed
        failed = failed or not equal

        reports.append({
            "query": query,
            "equivalent": equal,
            "local_total": local.get("total"),
            "distributed_total": distributed.get("total")
        })

        print(
            f"{'PASS' if equal else 'FAIL'} "
            f"query={query!r} "
            f"local={local.get('total')} "
            f"distributed={distributed.get('total')}"
        )

        if not equal:
            print("Local:", json.dumps(local, ensure_ascii=False))
            print("Distributed:", json.dumps(distributed, ensure_ascii=False))

    report = {
        "local_url": local_url,
        "distributed_url": distributed_url,
        "all_equivalent": not failed,
        "queries": reports
    }

    RESULTS.mkdir(parents=True, exist_ok=True)
    output = RESULTS / "equivalence-results.json"

    output.write_text(
        json.dumps(report, indent=2, ensure_ascii=False),
        encoding="utf-8"
    )

    print(f"Report: {output}")

    raise SystemExit(1 if failed else 0)


if __name__ == "__main__":
    main()
