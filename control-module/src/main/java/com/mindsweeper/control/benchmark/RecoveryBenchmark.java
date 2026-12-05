package com.mindsweeper.control.benchmark;

import com.mindsweeper.control.DistributedPipelineCoordinator;
import com.mindsweeper.control.PipelineState;

import com.mindsweeper.control.config.ControlConfig;

import com.mindsweeper.control.discovery.ConsulHttp;

import com.mindsweeper.control.messaging.ActiveMqTaskPublisher;
import com.mindsweeper.control.messaging.MessagingConfig;

import com.mindsweeper.control.state.ConsulStateRepository;
import com.mindsweeper.control.state.ConsulVersionedStore;
import com.mindsweeper.control.state.PublicationState;

import org.apache.activemq.ActiveMQConnectionFactory;
import org.apache.activemq.ActiveMQConnection;
import org.apache.activemq.command.ActiveMQQueue;

import java.util.Arrays;
import java.util.Locale;
import java.util.UUID;

public final class RecoveryBenchmark {

    public static void main(String[] args)
            throws Exception {

        int operations = args.length > 0
                ? Integer.parseInt(args[0])
                : 100;

        if (operations <= 0) {

            throw new IllegalArgumentException(
                    "Operations must be positive"
            );
        }

        String runId = UUID.randomUUID().toString();

        String prefix =
                "mindsweeper/benchmarks/recovery/"
                        + runId;

        String queue =
                "benchmark.recovery." + runId;

        var config = ControlConfig.fromEnvironment();

        var originalMessaging =
                MessagingConfig.fromEnvironment();

        var messaging = new MessagingConfig(
                originalMessaging.brokerUrl(),
                queue,
                originalMessaging.eventsQueue(),
                originalMessaging.maxRedeliveries(),
                originalMessaging.redeliveryDelayMs()
        );

        var http = new ConsulHttp(config);

        var repository = new ConsulStateRepository(
                new ConsulVersionedStore(
                        http,
                        prefix
                )
        );

        var publisher =
                new ActiveMqTaskPublisher(messaging);

        var coordinator =
                new DistributedPipelineCoordinator(
                        repository,
                        publisher,
                        "benchmark-recovery"
                );

        long[] latencies = new long[operations];

        int recovered = 0;
        int errors = 0;
        int staleRejected = 0;
        int samples = 0;

        double elapsedSeconds = 0;

        try {

            for (int bookId = 1;
                 bookId <= operations;
                 bookId++) {

                try {

                    var original =
                            coordinator.submitBook(bookId);

                    boolean claimed =
                            repository.transition(
                                    bookId,
                                    original.taskId(),
                                    original.attempt(),
                                    PipelineState.INGESTING,
                                    null
                            );

                    if (!claimed) {

                        throw new IllegalStateException(
                                "Unable to claim benchmark task"
                        );
                    }

                    boolean failed =
                            repository.markTerminalFailure(
                                    bookId,
                                    original.taskId(),
                                    "INGESTION",
                                    "Injected benchmark failure"
                            );

                    if (!failed) {

                        throw new IllegalStateException(
                                "Unable to inject failure"
                        );
                    }

                    long begin = System.nanoTime();

                    boolean retried =
                            coordinator.retryFailedBook(bookId);

                    long duration =
                            System.nanoTime() - begin;

                    elapsedSeconds +=
                            duration / 1_000_000_000.0;

                    var current =
                            repository.get(bookId)
                                    .orElseThrow();

                    boolean valid =
                            retried
                            && current.attempt()
                                    == original.attempt() + 1
                            && !current.taskId().equals(
                                    original.taskId()
                            )
                            && current.state()
                                    == PipelineState.PENDING
                            && current.publicationState()
                                    == PublicationState.PUBLISHED;

                    if (!valid) {

                        errors++;
                        continue;
                    }

                    boolean staleAccepted =
                            repository.transition(
                                    bookId,
                                    original.taskId(),
                                    original.attempt(),
                                    PipelineState.INGESTED,
                                    null
                            );

                    if (staleAccepted) {

                        errors++;
                        continue;
                    }

                    staleRejected++;

                    recovered++;

                    latencies[samples++] = duration;

                } catch (InterruptedException e) {

                    Thread.currentThread().interrupt();

                    throw e;

                } catch (Exception e) {

                    errors++;

                    System.err.println(
                            "Recovery benchmark error: book="
                                    + bookId
                                    + ", message="
                                    + e.getMessage()
                    );
                }
            }

            long[] measured =
                    Arrays.copyOf(latencies, samples);

            Arrays.sort(measured);

            double meanMs =
                    Arrays.stream(measured)
                            .average()
                            .orElse(Double.NaN)
                            / 1_000_000.0;

            double p95Ms = samples == 0
                    ? Double.NaN
                    : measured[
                            (int) Math.ceil(samples * 0.95) - 1
                    ] / 1_000_000.0;

            double maxMs = samples == 0
                    ? Double.NaN
                    : measured[samples - 1]
                            / 1_000_000.0;

            double successRate =
                    100.0 * recovered / operations;

            double throughput = elapsedSeconds == 0
                    ? Double.NaN
                    : recovered / elapsedSeconds;

            System.out.printf(
                    Locale.ROOT,
                    "%s,%d,%d,%d,%d,%.3f,"
                            + "%.6f,%.3f,%.3f,%.3f,%.3f%n",
                    runId,
                    operations,
                    recovered,
                    errors,
                    staleRejected,
                    successRate,
                    elapsedSeconds,
                    throughput,
                    meanMs,
                    p95Ms,
                    maxMs
            );

        } finally {

            try {

                ConsulHttp.requireOk(
                        http.request(
                                "DELETE",
                                "/v1/kv/" + prefix + "?recurse",
                                null
                        )
                );

            } finally {

                deleteBenchmarkQueue(
                        messaging.brokerUrl(),
                        queue
                );
            }
        }
    }

    private static void deleteBenchmarkQueue(
            String brokerUrl,
            String queue
    ) throws Exception {

        var factory =
                new ActiveMQConnectionFactory(brokerUrl);

        try (var connection = factory.createConnection()) {

            if (connection instanceof ActiveMQConnection activeMq) {

                activeMq.destroyDestination(
                        new ActiveMQQueue(queue)
                );
            }
        }
    }
}
