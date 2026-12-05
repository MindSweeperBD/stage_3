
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

    private final String searchServiceName;

    private final ScheduledExecutorService executor =
            Executors.newSingleThreadScheduledExecutor();

    private boolean started;

    public SearchVerificationService(
            ConsulStateRepository repository,
            ServiceDiscovery discovery,
            DiscoveredServiceClient client
    ) {

        this.repository =
                Objects.requireNonNull(repository);

        this.discovery =
                Objects.requireNonNull(discovery);

        this.client =
                Objects.requireNonNull(client);

        this.searchServiceName =
                System.getenv().getOrDefault(
                        "CONTROL_SEARCH_SERVICE",
                        "search-service"
                );

        if (searchServiceName.isBlank()) {

            throw new IllegalArgumentException(
                    "Invalid search service name"
            );
        }
    }

    public synchronized void start(long intervalMs) {

        if (intervalMs <= 0) {

            throw new IllegalArgumentException(
                    "Invalid verification interval"
            );
        }

        if (started) {

            return;
        }

        executor.scheduleWithFixedDelay(
                this::verify,
                intervalMs,
                intervalMs,
                TimeUnit.MILLISECONDS
        );

        started = true;

        LOG.info(
                "Search verification started: service={}, interval={}",
                searchServiceName,
                intervalMs
        );
    }

    public synchronized void verify() {

        try {

            var instances =
                    discovery.ready(searchServiceName);

            if (instances.isEmpty()) {

                return;
            }

            for (int bookId : repository.listBookIds()) {

                if (Thread.currentThread().isInterrupted()) {

                    return;
                }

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

                        boolean verified =
                                repository.transition(
                                        bookId,
                                        record.taskId(),
                                        record.attempt(),
                                        PipelineState.VERIFIED,
                                        null
                                );

                        if (verified) {

                            LOG.info(
                                    "Book verified: book={}, "
                                            + "service={}, instances={}",
                                    bookId,
                                    searchServiceName,
                                    instances.size()
                            );
                        }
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
