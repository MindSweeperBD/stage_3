package com.mindsweeper.control;

import com.mindsweeper.control.discovery.ServiceDiscovery;
import com.mindsweeper.control.discovery.DiscoveredServiceClient;
import com.mindsweeper.control.state.ConsulStateRepository;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Objects;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

public final class SearchVerificationService
        implements AutoCloseable {

    private static final Logger LOG =
            LoggerFactory.getLogger(
                    SearchVerificationService.class
            );

    private final ConsulStateRepository repository;
    private final ServiceDiscovery discovery;
    private final DiscoveredServiceClient client;

    private final ScheduledExecutorService executor =
            Executors.newSingleThreadScheduledExecutor();

    public SearchVerificationService(
            ConsulStateRepository repository,
            ServiceDiscovery discovery,
            DiscoveredServiceClient client
    ) {

        this.repository = Objects.requireNonNull(repository);
        this.discovery = Objects.requireNonNull(discovery);
        this.client = Objects.requireNonNull(client);
    }

    public void start(long intervalMs) {

        if (intervalMs <= 0) {

            throw new IllegalArgumentException(
                    "Invalid verification interval"
            );
        }

        executor.scheduleWithFixedDelay(
                this::verify,
                intervalMs,
                intervalMs,
                TimeUnit.MILLISECONDS
        );
    }

    public synchronized void verify() {

        try {

            var instances = discovery.ready("search");

            if (instances.isEmpty()) {
                return;
            }

            for (int bookId : repository.listBookIds()) {

                try {

                    var current = repository.get(bookId);

                    if (current.isEmpty()) {
                        continue;
                    }

                    var record = current.orElseThrow();

                    if (record.state()
                            != PipelineState.INDEXED) {

                        continue;
                    }

                    boolean visibleEverywhere = true;

                    for (var instance : instances) {

                        var response = client.get(
                                instance,
                                "/books/" + bookId
                        );

                        if (response.statusCode() != 200) {

                            visibleEverywhere = false;
                            break;
                        }
                    }

                    if (visibleEverywhere) {

                        repository.transition(
                                bookId,
                                record.taskId(),
                                record.attempt(),
                                PipelineState.VERIFIED,
                                null
                        );
                    }

                } catch (InterruptedException e) {

                    Thread.currentThread().interrupt();
                    return;

                } catch (Exception e) {

                    LOG.warn(
                            "Verification failed for book={}",
                            bookId,
                            e
                    );
                }
            }

        } catch (InterruptedException e) {

            Thread.currentThread().interrupt();

        } catch (Exception e) {

            LOG.warn(
                    "Search verification cycle failed",
                    e
            );
        }
    }

    @Override
    public void close() {

        executor.shutdownNow();
    }
}
