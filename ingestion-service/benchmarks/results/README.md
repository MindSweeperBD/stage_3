# Ingestion Service — Benchmark & Fault-Tolerance Results

This document summarizes the performance, resource consumption, and fault-tolerance evaluation of the **Distributed Ingestion Service (`com.mindsweeper.ingestion`)** across Stage 2 component baselines and Stage 3 distributed cluster experiments:

1. **Stage 3 Distributed Throughput & Crawler Scaling (`stage3_throughput.csv`)** across 1, 2, 3, and 4 replicated crawler instances consuming from **Apache ActiveMQ 6.3.2**.
2. **Stage 3 Document Storage, Replication Traffic & Resource Consumption (`stage3_storage_resources.csv`)** per cluster node.
3. **Stage 3 Chaos Engineering, Node-Failure Recovery & SHA-256 Data Integrity (`stage3_fault_recovery.csv`)**.
4. **Stage 2 Local Component Microbenchmarks (`jmh-results.csv` and `storage.csv`)**.

## Host and Runtime Environment

- **Operating System:** Windows 11 (`10.0.26200`)
- **JVM Runtime:** OpenJDK `21.0.11+9-LTS` (compiled for Java 17 release target)
- **Messaging Broker:** Apache ActiveMQ Classic `6.3.2` (`jakarta.jms-api 3.1.0`, `queuePrefetch = 1`, `Session.CLIENT_ACKNOWLEDGE`)
- **Benchmark Entry Point:** `com.mindsweeper.ingestion.benchmark.DistributedIngestionBenchmarkRunner`

To reproduce all Stage 3 CSV files from `ingestion-service/`:

```powershell
mvn test-compile exec:java "-Dexec.mainClass=com.mindsweeper.ingestion.benchmark.DistributedIngestionBenchmarkRunner" "-Dexec.classpathScope=test"
```

---

## 1. Distributed Ingestion Throughput & Scaling (`stage3_throughput.csv`)

Each configuration runs a **2-book warm-up** (`9001..9002`) followed by a timed measurement window of **24 Gutenberg books** (`1001..1024`, ~23 KB per book, with a controlled 35 ms upstream source transfer delay). The completion point is reached only when all 24 books are completely stored (`.complete`), verified by SHA-256 (`.manifest.json`), and replicated across all active crawler nodes.

| Run ID | Configuration | Crawler Instances | Books Completed | Elapsed (ms) | Throughput (docs/s) | Mean Task Latency (ms) | p95 Task Latency (ms) | Max Latency (ms) | Source Downloads | Duplicate Downloads | SHA-256 Verified |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| `run-20261129-192524-baseline-1-crawler` | `baseline-1-crawler` | 1 | 24 / 24 | 1456 | **16.48** | 57.33 | 67.00 | 75.00 | 24 | 0 | 24 |
| `run-20261129-192524-scaled-2-crawlers` | `scaled-2-crawlers` | 2 | 24 / 24 | 964 | **24.90** | 76.67 | 93.00 | 93.00 | 24 | 0 | 24 |
| `run-20261129-192524-scaled-3-crawlers` | `scaled-3-crawlers` | 3 | 24 / 24 | 855 | **28.07** | 99.29 | 115.00 | 129.00 | 24 | 0 | 24 |
| `run-20261129-192524-scaled-4-crawlers` | `scaled-4-crawlers` | 4 | 24 / 24 | 867 | **27.68** | 130.33 | 152.00 | 156.00 | 24 | 0 | 24 |

### Interpretation notes

- **Parallel download speedup:** Scaling from `1` to `2` crawlers increases ingestion throughput by **+51.1%** (`16.48 -> 24.90 docs/s`), and scaling to `3` crawlers increases throughput by **+70.3%** (`28.07 docs/s`).
- **Replication trade-off at 4 crawlers:** Because each crawler synchronously replicates newly downloaded bundles to $N - 1$ peers (`PUT /ingest/books/{book_id}/replica`) before acknowledging the task in ActiveMQ, individual mean task latency grows with $N$ (`57.33 ms` at 1 node vs. `130.33 ms` at 4 nodes). At 4 process replicas on a single host, the $O(N - 1)$ peer replication traffic balances out the parallel download gains.
- **Zero duplicate downloads:** Across all four configurations, `source_downloads = 24` and `duplicate_downloads = 0`, confirming that ActiveMQ competing consumers (`queuePrefetch = 1`) and peer deduplication prevent redundant external downloads.

---

## 2. Document Storage, Replication Traffic & Resource Consumption (`stage3_storage_resources.csv`)

Measurements include the 2 warm-up books plus the 24 measured books (**26 complete books per node**, stored as **104 files** across **27 directories**: `header.txt`, `body.txt`, `.manifest.json`, and `.complete` per book).

| Run ID | Configuration | Node ID | Worker ID | Complete Books | Primary Tasks | Replica Tasks | Files | Datalake Bytes | Network Replication Bytes | CPU Load (%) | JVM Heap (MB) |
|---|---|---|---|---:|---:|---:|---:|---:|---:|---:|---:|
| `run-20261129-192524-baseline-1-crawler` | `baseline-1-crawler` | `node-1` | `worker-crawler-1` | 26 | 26 | 0 | 104 | 600,782 | 0 | 5.96 | 44.69 |
| `run-20261129-192524-scaled-2-crawlers` | `scaled-2-crawlers` | `node-1` | `worker-crawler-1` | 26 | 13 | 13 | 104 | 600,782 | 300,391 | 11.57 | 40.35 |
| `run-20261129-192524-scaled-2-crawlers` | `scaled-2-crawlers` | `node-2` | `worker-crawler-2` | 26 | 13 | 13 | 104 | 600,782 | 300,391 | 11.57 | 40.35 |
| `run-20261129-192524-scaled-3-crawlers` | `scaled-3-crawlers` | `node-1` | `worker-crawler-1` | 26 | 9 | 17 | 104 | 600,782 | 415,926 | 17.26 | 38.63 |
| `run-20261129-192524-scaled-3-crawlers` | `scaled-3-crawlers` | `node-2` | `worker-crawler-2` | 26 | 9 | 17 | 104 | 600,782 | 415,926 | 17.26 | 38.63 |
| `run-20261129-192524-scaled-3-crawlers` | `scaled-3-crawlers` | `node-3` | `worker-crawler-3` | 26 | 8 | 18 | 104 | 600,782 | 369,712 | 17.26 | 38.63 |
| `run-20261129-192524-scaled-4-crawlers` | `scaled-4-crawlers` | `node-1` | `worker-crawler-1` | 26 | 7 | 19 | 104 | 600,782 | 485,247 | 19.37 | 47.74 |
| `run-20261129-192524-scaled-4-crawlers` | `scaled-4-crawlers` | `node-2` | `worker-crawler-2` | 26 | 7 | 19 | 104 | 600,782 | 485,247 | 19.37 | 47.74 |
| `run-20261129-192524-scaled-4-crawlers` | `scaled-4-crawlers` | `node-3` | `worker-crawler-3` | 26 | 6 | 20 | 104 | 600,782 | 415,926 | 19.37 | 47.74 |
| `run-20261129-192524-scaled-4-crawlers` | `scaled-4-crawlers` | `node-4` | `worker-crawler-4` | 26 | 6 | 20 | 104 | 600,782 | 415,926 | 19.37 | 47.74 |

### Interpretation notes

- **Balanced work distribution:** ActiveMQ `queuePrefetch = 1` distributes primary downloads evenly across crawlers (`13 / 13` for 2 nodes, `9 / 9 / 8` for 3 nodes, and `7 / 7 / 6 / 6` for 4 nodes).
- **Storage and memory footprint:** Full document replication stores `600,782 bytes` (~587 KB for 26 books, including ~200 bytes per `.manifest.json`) on each replica node while keeping JVM heap usage stable between **38.6 MB and 47.7 MB**.

---

## 3. Chaos Engineering, Node-Failure Recovery & Data Integrity (`stage3_fault_recovery.csv`)

| Run ID | Scenario | Initial Crawlers | Surviving Crawlers | Failed Node | Takeover Node | Books Submitted | Books Completed | Total Retries | Takeover / Recovery (ms) | Duplicate Downloads | SHA-256 Verified | Corrupted Detected | Permanent Data Loss |
|---|---|---:|---:|---|---|---:|---:|---:|---:|---:|---:|---:|---:|
| `run-20261129-192524-fault-1-node-crash` | `1_node_crash_mid_ingestion` | 2 | 1 | `node-1` | `node-2` | 12 | 12 | 1 | **50** | 0 | 12 | 0 | 0 |
| `run-20261129-192524-fault-transient-retries` | `transient_failures_automatic_retries` | 1 | 1 | `none` | `node-1` | 9 | 9 | 3 | **313** | 0 | 9 | 0 | 0 |
| `run-20261129-192524-fault-integrity-audit` | `sha256_corruption_detection_audit` | 1 | 1 | `disk_corruption_4003` | `node-1` | 6 | 5 | 0 | **5** | 0 | 5 | **1** | 0 |

### What this table shows

1. **`1_node_crash_mid_ingestion`:** Two crawlers (`node-1` and `node-2`) actively consume 12 books from `ingestion.tasks`. On its 3rd book, `node-1` suffers a sudden crash before calling `rawMessage.acknowledge()`. ActiveMQ detects the aborted consumer session and redelivers the unacknowledged message (`attempt = 2`) to `node-2`, which completes the takeover in **50 ms** with **12/12 verified books** and **0 permanent data loss**.
2. **`transient_failures_automatic_retries`:** One out of every three books fails on attempt 1 with a simulated `HTTP 503` upstream error. ActiveMQ's `RedeliveryPolicy` automatically retries the 3 failed tasks (`total_retries = 3`), completing all **9/9 books** with verified SHA-256 manifests.
3. **`sha256_corruption_detection_audit`:** After storing 6 valid books, `4003/body.txt` is modified on disk to simulate storage corruption. Running `store.verifyAll()` (`GET /ingest/verify`) immediately detects the mismatch (`corrupted_books_detected = 1`, `status = "checksum_mismatch"`).
