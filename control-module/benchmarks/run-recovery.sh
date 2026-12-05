#!/usr/bin/env bash

set -euo pipefail

cd "$(dirname "$0")/.."

mkdir -p benchmarks/results

OUTPUT="benchmarks/results/recovery.csv"
JAR="target/control-module.jar"

CLASS="com.mindsweeper.control.benchmark.RecoveryBenchmark"

if [[ ! -f "$JAR" ]]; then
    mvn clean package
fi

echo "run_id,operations,recovered,errors,stale_rejected,success_rate_pct,elapsed_seconds,throughput_ops_s,mean_ms,p95_ms,max_ms" > "$OUTPUT"

for operations in 10 50 100 200; do

    echo "Warm-up: operations=$operations"

    java -cp "$JAR" "$CLASS" \
        5 > /dev/null

    for repetition in 1 2 3 4 5; do

        echo "Recovery: operations=$operations repetition=$repetition"

        java -cp "$JAR" "$CLASS" "$operations" \
            | tail -n 1 >> "$OUTPUT"

    done

done

echo "Recovery benchmark completed."
echo "Results: $OUTPUT"
