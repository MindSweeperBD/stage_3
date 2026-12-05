package com.mindsweeper.control.benchmark;

import com.mindsweeper.control.config.ControlConfig;
import com.mindsweeper.control.discovery.ConsulHttp;
import com.mindsweeper.control.discovery.ServiceDiscovery;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Locale;
import java.util.UUID;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;

public final class DiscoveryBenchmark {

    private record Result(
            int instances,
            boolean error,
            long latencyNs
    ) {}

    public static void main(String[] args)
            throws Exception {

        String service = args.length > 0
                ? args[0]
                : "search";

        int concurrency = args.length > 1
                ? Integer.parseInt(args[1])
                : 4;

        int operations = args.length > 2
                ? Integer.parseInt(args[2])
                : 1000;

        if (concurrency <= 0 || operations <= 0) {

            throw new IllegalArgumentException(
                    "Invalid benchmark parameters"
            );
        }

        String runId = UUID.randomUUID().toString();

        var config = ControlConfig.fromEnvironment();

        var http = new ConsulHttp(config);

        var discovery = new ServiceDiscovery(http);

        var executor =
                Executors.newFixedThreadPool(concurrency);

        var start = new CountDownLatch(1);

        var futures =
                new ArrayList<Future<Result>>();

        try {

            for (int i = 0; i < operations; i++) {

                futures.add(executor.submit(() -> {

                    start.await();

                    long begin = System.nanoTime();

                    try {

                        var instances =
                                discovery.ready(service);

                        return new Result(
                                instances.size(),
                                false,
                                System.nanoTime() - begin
                        );

                    } catch (InterruptedException e) {

                        Thread.currentThread().interrupt();

                        throw e;

                    } catch (Exception e) {

                        return new Result(
                                0,
                                true,
                                System.nanoTime() - begin
                        );
                    }
                }));
            }

            long benchmarkStart = System.nanoTime();

            start.countDown();

            int successful = 0;
            int errors = 0;
            int emptyResponses = 0;

            long totalInstances = 0;

            long[] latencies = new long[operations];

            for (int i = 0; i < operations; i++) {

                Result result = futures.get(i).get();

                latencies[i] = result.latencyNs();

                if (result.error()) {

                    errors++;

                } else {

                    successful++;

                    totalInstances += result.instances();

                    if (result.instances() == 0) {

                        emptyResponses++;
                    }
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

            double meanInstances =
                    successful == 0
                            ? 0
                            : (double) totalInstances
                                    / successful;

            System.out.printf(
                    Locale.ROOT,
                    "%s,%s,%d,%d,%d,%d,%d,"
                            + "%.3f,%.6f,%.3f,"
                            + "%.3f,%.3f,%.3f%n",
                    runId,
                    service,
                    concurrency,
                    operations,
                    successful,
                    errors,
                    emptyResponses,
                    meanInstances,
                    elapsedSeconds,
                    throughput,
                    meanMs,
                    p95Ms,
                    maxMs
            );

        } finally {

            executor.shutdownNow();
        }
    }
}
