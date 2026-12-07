#!/usr/bin/env bash

set -euo pipefail

INTERVAL="${1:-1}"
DURATION="${2:-60}"
OUTPUT="${3:-../benchmarks/results/node-metrics.csv}"
PID="${SEARCH_PID:-}"

if [[ -z "$PID" ]]; then
    PID="$(powershell.exe -NoProfile -Command \
        '$p = Get-CimInstance Win32_Process | Where-Object { $_.Name -eq "java.exe" -and $_.CommandLine -match "search-service" } | Select-Object -First 1; if ($p) { $p.ProcessId }' | tr -d '\r')"
fi

if [[ -z "$PID" ]] || ! powershell.exe -NoProfile -Command "Get-Process -Id $PID -ErrorAction Stop | Out-Null" >/dev/null 2>&1; then
    echo "Set SEARCH_PID to the search-service JVM PID, or start it with a command containing search-service." >&2
    exit 1
fi

mkdir -p "$(dirname "$OUTPUT")"
echo "timestamp,pid,cpu_percent,rss_kb,vsz_kb,host_rx_bytes,host_tx_bytes" > "$OUTPUT"

end=$((SECONDS + DURATION))

while (( SECONDS < end )); do
    timestamp="$(date -Is)"

    metrics="$(powershell.exe -NoProfile -Command \
        '$p = Get-Process -Id '"$PID"' -ErrorAction Stop; $cpu = [math]::Round($p.CPU, 2); $rss = [math]::Round($p.WorkingSet64 / 1KB); $vsz = [math]::Round($p.VirtualMemorySize64 / 1KB); $net = Get-NetAdapterStatistics | Measure-Object -Property ReceivedBytes,SentBytes -Sum; $rx = (Get-NetAdapterStatistics | Measure-Object -Property ReceivedBytes -Sum).Sum; $tx = (Get-NetAdapterStatistics | Measure-Object -Property SentBytes -Sum).Sum; Write-Output "$cpu $rss $vsz $rx $tx"' | tr -d '\r')"

    read -r cpu rss vsz rx tx <<< "$metrics"

    echo "$timestamp,$PID,$cpu,$rss,$vsz,$rx,$tx" >> "$OUTPUT"

    sleep "$INTERVAL"
done

echo "Metrics written to $OUTPUT"
