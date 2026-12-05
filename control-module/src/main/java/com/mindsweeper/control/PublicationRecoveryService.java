package com.mindsweeper.control;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Collection;
import java.util.Objects;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

public final class PublicationRecoveryService
        implements AutoCloseable {

    private static final Logger LOG =
            LoggerFactory.getLogger(
                    PublicationRecoveryService.class
            );

    @FunctionalInterface
    public interface BookIdSource {

        Collection<Integer> get() throws Exception;
    }

    private final DistributedPipelineCoordinator coordinator;

    private final BookIdSource bookIds;

    private final ScheduledExecutorService executor =
            Executors.newSingleThreadScheduledExecutor();

    private final long intervalMs;

    private boolean started;

    public PublicationRecoveryService(
            DistributedPipelineCoordinator coordinator,
            BookIdSource bookIds,
            long intervalMs
    ) {

        this.coordinator =
                Objects.requireNonNull(coordinator);

        this.bookIds =
                Objects.requireNonNull(bookIds);

        if (intervalMs <= 0) {
            throw new IllegalArgumentException(
                    "Invalid recovery interval"
            );
        }

        this.intervalMs = intervalMs;
    }

    public synchronized void start() {

        if (started) {
            return;
        }

        executor.scheduleWithFixedDelay(
                this::recover,
                0,
                intervalMs,
                TimeUnit.MILLISECONDS
        );

        started = true;
    }

    public synchronized void recover() {

        try {

            for (int bookId : bookIds.get()) {

                if (Thread.currentThread().isInterrupted()) {
                    return;
                }

                try {

                    var current = coordinator.getBook(bookId);

                    if (current.isEmpty()) {
                        continue;
                    }

                    var record = current.orElseThrow();

                    if (record.state() == PipelineState.FAILED) {

                        if (coordinator.retryFailedBook(bookId)) {

                            LOG.info(
                                    "Recovered failed pipeline: book={}",
                                    bookId
                            );
                        }

                    } else if (record.state()
                            == PipelineState.PENDING) {

                        if (coordinator.publishPending(bookId)) {

                            LOG.info(
                                    "Recovered publication: book={}",
                                    bookId
                            );
                        }
                    }

                } catch (InterruptedException e) {

                    Thread.currentThread().interrupt();
                    return;

                } catch (Exception e) {

                    LOG.warn(
                            "Recovery failed for book={}",
                            bookId,
                            e
                    );
                }
            }

        } catch (InterruptedException e) {

            Thread.currentThread().interrupt();

        } catch (Exception e) {

            LOG.error(
                    "Unable to execute recovery cycle",
                    e
            );
        }
    }

    @Override
    public void close() {

        executor.shutdownNow();
    }
}
