#!/usr/bin/env bash

set -euo pipefail

cd "$(dirname "$0")/.."

mkdir -p benchmarks/results

OUTPUT="benchmarks/results/coordination.csv"
JAR="target/control-module.jar"

CLASS="com.mindsweeper.control.benchmark.CoordinationBenchmark"

if [[ ! -f "$JAR" ]]; then
    echo "Building Control Module..."
    mvn clean package
fi

echo "run_id,concurrency,operations,unique_books,successful_claims,duplicate_claims,errors,elapsed_seconds,throughput_ops_s,mean_ms,p95_ms,max_ms" > "$OUTPUT"

for concurrency in 1 2 4 8; do

    echo "Warm-up: concurrency=$concurrency"

    java -cp "$JAR" "$CLASS" \
        "$concurrency" 100 10 > /dev/null

    for repetition in 1 2 3 4 5; do

        echo "Concurrency=$concurrency repetition=$repetition"

        java -cp "$JAR" "$CLASS" \
            "$concurrency" 1000 100 >> "$OUTPUT"

    done

done

echo "Benchmark completed."
echo "Results: $OUTPUT"
