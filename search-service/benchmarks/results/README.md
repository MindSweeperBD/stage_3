# Search Service — Benchmark Results

This document summarizes the performance evaluation of the **Search Service (`com.mindsweeper.search`)** for Stage 3. The current results cover two complementary dimensions:

1. **Internal search operation latency**, measured with JMH 1.37.
2. **HTTP concurrency and throughput scaling**, measured against a running Search Service instance using multiple simultaneous client threads.

These measurements provide a baseline for evaluating the search service under concurrent workloads and comparing future distributed deployments.

## Host Environment

- **System:** `Windows-11-10.0.26100-SP0`
- **Processor:** `AMD64 Family 23 Model 8 Stepping 2, AuthenticAMD`
- **Python Version:** `3.14.0`

---

## 1. JMH Component Microbenchmarks (`jmh-results.csv`)

This benchmark evaluates internal Search Service operations using JMH 1.37. The measurements report average execution time per operation (`avgt`, in `ms/op`) and the 99.9% confidence interval (`Error ±`).

| Operation | Mode | Threads | Samples | Score (ms/op) | Error ± (99.9%) |
|-----------|------|---------|---------|---------------|-----------------|
| `filteredSearch` | `avgt` | 1 | 10 | 7.3710 | ± 3.9812 |
| `keywordSearch` | `avgt` | 1 | 10 | 11.9324 | ± 0.4876 |
| `tokenizeQuery` | `avgt` | 1 | 10 | 0.0040 | ± 0.0003 |

### What this table shows:

- **`tokenizeQuery`:** Measures query normalization and tokenization. Its average execution time is approximately 0.004 ms (4 microseconds), representing a very small portion of the overall search processing cost.

- **`keywordSearch`:** Measures keyword-based searching without metadata filters. Its average execution time is approximately 11.93 ms per operation.

- **`filteredSearch`:** Measures searching with metadata filters. Its average execution time is approximately 7.37 ms, around 38% lower than `keywordSearch`. This suggests that applying filters can reduce the amount of work required during search execution.

- **Measurement variability:** `filteredSearch` presents a relatively large confidence interval compared with its average score. Its results should therefore be interpreted with some caution.

---

## 2. Concurrent HTTP Thread Scaling (`concurrency-results.csv`)

This benchmark evaluates the HTTP performance of a running Search Service instance under increasing client concurrency.

It sends simultaneous search requests using 1, 2, 4 and 8 client threads, recording:

- **Total Requests:** Number of HTTP requests executed.
- **Average Latency:** Average response time in milliseconds.
- **p95 Latency:** Response time below which 95% of requests completed.
- **Throughput:** Number of requests processed per second.

### Results

| Client Threads | Total Requests | Avg Latency (ms) | p95 Latency (ms) | Throughput (req/s) |
|----------------|----------------|------------------|------------------|--------------------|
| 1 | 40 | 27.672 | 31.024 | 35.68 |
| 2 | 80 | 12.459 | 15.594 | 159.37 |
| 4 | 160 | 12.001 | 15.742 | 325.00 |
| 8 | 320 | 17.878 | 28.871 | 430.20 |

### What this table shows:

- **Throughput scaling:** Increasing the number of client threads improves throughput considerably. The service goes from 35.68 requests/sec with one thread to 430.20 requests/sec with eight threads, representing approximately 12 times the initial throughput.

- **Improved latency with moderate concurrency:** Average latency decreases from 27.67 ms with one thread to approximately 12 ms with two and four threads. This indicates that the service benefits from handling multiple requests concurrently.

- **Latency under higher concurrency:** At eight threads, average latency increases to 17.88 ms, while p95 latency reaches 28.87 ms. Although throughput continues to increase, response times also become higher under this workload.

- **Concurrency limits:** The results suggest that increasing concurrency improves overall request-processing capacity, but the performance gains become less pronounced as the number of simultaneous clients grows.

Overall, the measurements demonstrate that the Search Service can handle concurrent HTTP requests while maintaining relatively low response times.

---

## 3. Performance Evaluation

The current measurements establish a baseline for the Search Service's internal performance and HTTP concurrency.

For the distributed deployment evaluation, these results can be used as a reference when comparing:

- **Architecture A:** Multiple Search Service instances using independent local datamart copies.
- **Architecture B:** Multiple Search Service instances using a distributed in-memory index with Hazelcast.
- **Load balancing:** Request distribution across multiple Search Service instances through Nginx.
- **Service discovery:** Registration and discovery of available Search Service instances through Consul.

To complete the distributed performance evaluation, additional measurements should be collected for different architectures and deployment configurations.

These should include throughput, average and p95 latency, maximum latency, errors and timeouts, resource consumption, and behavior during node failures or Hazelcast rebalancing.

The current results do not include those distributed or fault-tolerance measurements.

---

## 4. Generated Plots Description

The benchmark results can be represented using the following plots:

- **`jmh-latency.png` (Component Latency Bar Chart):**
  Displays the average execution time and 99.9% confidence intervals for `filteredSearch`, `keywordSearch` and `tokenizeQuery`. It highlights the difference between keyword searching, filtered searching and query tokenization.

- **`concurrency-scaling.png` (HTTP Throughput and Latency Scaling):**
  Displays throughput, average latency and p95 latency as the number of concurrent client threads increases from 1 to 8. It illustrates the improvement