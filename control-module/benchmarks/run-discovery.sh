
#!/usr/bin/env bash

set -euo pipefail

cd "$(dirname "$0")/.."

mkdir -p benchmarks/results

OUTPUT="benchmarks/results/discovery.csv"

JAR="target/control-module.jar"

CLASS="com.mindsweeper.control.benchmark.DiscoveryBenchmark"

SERVICE="${1:-${CONTROL_SEARCH_SERVICE:-search-service}}"

if [[ ! -f "$JAR" ]]; then

    mvn clean package

fi

echo "run_id,service,concurrency,operations,successful,errors,empty_responses,mean_instances,elapsed_seconds,throughput_ops_s,mean_ms,p95_ms,max_ms" > "$OUTPUT"

for concurrency in 1 2 4 8; do

    echo "Warm-up: concurrency=$concurrency"

    java -cp "$JAR" "$CLASS" \
        "$SERVICE" "$concurrency" 100 > /dev/null

    for repetition in 1 2 3 4 5; do

        echo "Discovery: concurrency=$concurrency repetition=$repetition"

        java -cp "$JAR" "$CLASS" \
            "$SERVICE" "$concurrency" 1000 |
            awk -F',' '
                NF == 13 && $3 ~ /^[0-9]+$/ {
                    row = $0
                }
                END {
                    if (row == "") exit 1
                    print row
                }
            ' >> "$OUTPUT"

    done

done

echo "Discovery benchmark completed."

echo "Results: $OUTPUT"
