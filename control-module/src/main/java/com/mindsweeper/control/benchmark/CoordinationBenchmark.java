package com.mindsweeper.control.benchmark;

import com.mindsweeper.control.config.ControlConfig;
import com.mindsweeper.control.discovery.ConsulHttp;
import com.mindsweeper.control.state.ConsulStateRepository;
import com.mindsweeper.control.state.ConsulVersionedStore;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;

public final class CoordinationBenchmark {

    private record Result(
            boolean claimed,
            boolean error,
            long latencyNs
    ) {}

    public static void main(String[] args)
            throws Exception {

        int concurrency = args.length > 0
                ? Integer.parseInt(args[0])
                : 4;

        int operations = args.length > 1
                ? Integer.parseInt(args[1])
                : 1000;

        int uniqueBooks = args.length > 2
                ? Integer.parseInt(args[2])
                : 100;

        if (concurrency <= 0
                || operations <= 0
                || uniqueBooks <= 0
                || uniqueBooks > operations) {

            throw new IllegalArgumentException(
                    "Invalid benchmark parameters"
            );
        }

        String runId = UUID.randomUUID().toString();

        String prefix =
                "mindsweeper/benchmarks/" + runId;

        var config = ControlConfig.fromEnvironment();

        var http = new ConsulHttp(config);

        var repository = new ConsulStateRepository(
                new ConsulVersionedStore(
                        http,
                        prefix
                )
        );

        var executor =
                Executors.newFixedThreadPool(concurrency);

        var start = new CountDownLatch(1);

        var futures =
                new ArrayList<
                        java.util.concurrent.Future<Result>
                        >();

        try {

            for (int i = 0; i < operations; i++) {

                final int bookId =
                        1 + i % uniqueBooks;

                futures.add(executor.submit(() -> {

                    start.await();

                    long begin = System.nanoTime();

                    try {

                        boolean claimed =
                                repository.claim(
                                        bookId,
                                        Thread.currentThread()
                                                .getName()
                                ).isPresent();

                        return new Result(
                                claimed,
                                false,
                                System.nanoTime() - begin
                        );

                    } catch (InterruptedException e) {

                        Thread.currentThread().interrupt();

                        throw e;

                    } catch (Exception e) {

                        return new Result(
                                false,
                                true,
                                System.nanoTime() - begin
                        );
                    }
                }));
            }

            long benchmarkStart = System.nanoTime();

            start.countDown();

            int successful = 0;
            int duplicates = 0;
            int errors = 0;

            long[] latencies = new long[operations];

            for (int i = 0; i < operations; i++) {

                Result result = futures.get(i).get();

                latencies[i] = result.latencyNs();

                if (result.error()) {
                    errors++;
                } else if (result.claimed()) {
                    successful++;
                } else {
                    duplicates++;
                }
            }

            double elapsedSeconds =
                    (System.nanoTime() - benchmarkStart)
                            / 1_000_000_000.0;

            Arrays.sort(latencies);

            double meanMs =
                    Arrays.stream(latencies)
                            .average()
                            .orElse(0)
                            / 1_000_000.0;

            int p95Index =
                    (int) Math.ceil(operations * 0.95) - 1;

            double p95Ms =
                    latencies[p95Index] / 1_000_000.0;

            double maxMs =
                    latencies[operations - 1]
                            / 1_000_000.0;

            double throughput =
                    operations / elapsedSeconds;

            System.out.printf(
                    java.util.Locale.ROOT,
                    "%s,%d,%d,%d,%d,%d,%d,"
                            + "%.6f,%.3f,%.3f,%.3f,%.3f%n",
                    runId,
                    concurrency,
                    operations,
                    uniqueBooks,
                    successful,
                    duplicates,
                    errors,
                    elapsedSeconds,
                    throughput,
                    meanMs,
                    p95Ms,
                    maxMs
            );

        } finally {

            executor.shutdownNow();

            ConsulHttp.requireOk(
                    http.request(
                            "DELETE",
                            "/v1/kv/" + prefix + "?recurse",
                            null
                    )
            );
        }
    }
}
