
#!/usr/bin/env bash

set -euo pipefail

BASE="${1:-http://localhost:7003}"

paths=(
    "/health/live"
    "/health/ready"
    "/status"
    "/internal/cluster"
    "/search/filters"
    "/search?q=adventure"
    "/search?q=adventure&language=en&offset=0&limit=5"
    "/search?q=adventure&author=Austen&language=en&year=1813"
    "/search?q=nonexistenttermxyz"
    "/books/1342"
)

for path in "${paths[@]}"; do
    echo "GET $path"

    if [[ "$path" == /internal/* ]]; then
        curl --fail-with-body -sS \
            -H "X-Internal-Token: ${INTERNAL_API_TOKEN:?INTERNAL_API_TOKEN is required}" \
            "$BASE$path"
    else
        curl --fail-with-body -sS "$BASE$path"
    fi

    echo
done

echo "POST /internal/index/reload"

curl --fail-with-body -sS \
    -X POST \
    -H "X-Internal-Token: ${INTERNAL_API_TOKEN:?INTERNAL_API_TOKEN is required}" \
    "$BASE/internal/index/reload"

echo

echo "Checking missing 'q' parameter (expected HTTP 400):"
curl -s -o /dev/null -w '%{http_code}\n' "$BASE/search"

echo "Checking invalid 'limit' parameter (expected HTTP 400):"
curl -s -o /dev/null -w '%{http_code}\n' "$BASE/search?q=adventure&limit=500"
