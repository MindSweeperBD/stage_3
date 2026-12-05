
package com.mindsweeper.control;

import com.mindsweeper.control.messaging.IngestionTaskMessage;
import com.mindsweeper.control.messaging.TaskPublisher;
import com.mindsweeper.control.state.ConsulStateRepository;
import com.mindsweeper.control.state.PipelineRecord;

import jakarta.jms.JMSException;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;

public final class DistributedPipelineCoordinator {

    private static final Logger LOG =
            LoggerFactory.getLogger(
                    DistributedPipelineCoordinator.class
            );

    private static final long DEFAULT_LEASE_MS = 30_000;

    private static final int MAX_PIPELINE_ATTEMPTS = 3;

    private final ConsulStateRepository repository;
    private final TaskPublisher publisher;
    private final String coordinatorId;
    private final long publicationLeaseMs;

    public DistributedPipelineCoordinator(
            ConsulStateRepository repository,
            TaskPublisher publisher,
            String coordinatorId
    ) {

        this(
                repository,
                publisher,
                coordinatorId,
                DEFAULT_LEASE_MS
        );
    }

    public DistributedPipelineCoordinator(
            ConsulStateRepository repository,
            TaskPublisher publisher,
            String coordinatorId,
            long publicationLeaseMs
    ) {

        this.repository =
                Objects.requireNonNull(repository);

        this.publisher =
                Objects.requireNonNull(publisher);

        this.coordinatorId =
                Objects.requireNonNull(coordinatorId);

        if (coordinatorId.isBlank()
                || publicationLeaseMs <= 0) {

            throw new IllegalArgumentException(
                    "Invalid coordinator configuration"
            );
        }

        this.publicationLeaseMs =
                publicationLeaseMs;
    }

    public PipelineRecord submitBook(int bookId)
            throws IOException,
            InterruptedException,
            JMSException {

        if (bookId <= 0) {

            throw new IllegalArgumentException(
                    "Invalid book ID"
            );
        }

        var claimed = repository.claim(
                bookId,
                coordinatorId
        );

        if (claimed.isPresent()) {

            LOG.info(
                    "Pipeline created: book={}, task={}, "
                            + "coordinator={}",
                    bookId,
                    claimed.get().taskId(),
                    coordinatorId
            );
        }

        publishPending(bookId);

        return repository.get(bookId)
                .orElseThrow(() -> new IOException(
                        "Pipeline record not found"
                ));
    }

    public boolean retryFailedBook(int bookId)
            throws IOException,
            InterruptedException,
            JMSException {

        var current = repository.get(bookId);

        if (current.isEmpty()) {

            return false;
        }

        PipelineRecord record =
                current.orElseThrow();

        if (record.state() != PipelineState.FAILED) {

            return false;
        }

        if (record.attempt() >= MAX_PIPELINE_ATTEMPTS) {

            LOG.warn(
                    "Retry limit reached: book={}, attempts={}",
                    bookId,
                    record.attempt()
            );

            return false;
        }

        var retried = repository.retry(
                bookId,
                record.taskId(),
                coordinatorId
        );

        if (retried.isEmpty()) {

            return false;
        }

        PipelineRecord recovered =
                retried.orElseThrow();

        LOG.info(
                "Pipeline retry created: book={}, oldTask={}, "
                        + "newTask={}, attempt={}",
                bookId,
                record.taskId(),
                recovered.taskId(),
                recovered.attempt()
        );

        publishPending(bookId);

        return true;
    }

    public boolean publishPending(int bookId)
            throws IOException,
            InterruptedException,
            JMSException {

        String reservationId =
                coordinatorId + "-" + UUID.randomUUID();

        var reservation =
                repository.reservePublication(
                        bookId,
                        reservationId,
                        publicationLeaseMs
                );

        if (reservation.isEmpty()) {

            return false;
        }

        PipelineRecord record =
                reservation.orElseThrow();

        var message = new IngestionTaskMessage(
                record.taskId(),
                record.bookId(),
                record.attempt(),
                System.currentTimeMillis()
        );

        try {

            publisher.publish(message);

        } catch (JMSException e) {

            LOG.error(
                    "Publication failed: book={}, task={}. "
                            + "Reservation will expire.",
                    bookId,
                    record.taskId(),
                    e
            );

            throw e;
        }

        boolean confirmed = repository.markPublished(
                bookId,
                record.taskId(),
                record.attempt(),
                reservationId
        );

        if (!confirmed) {

            LOG.warn(
                    "Publication sent but confirmation "
                            + "was not recorded: book={}, task={}",
                    bookId,
                    record.taskId()
            );

            return false;
        }

        LOG.info(
                "Task published: book={}, task={}, "
                        + "coordinator={}",
                bookId,
                record.taskId(),
                coordinatorId
        );

        return true;
    }

    public Optional<PipelineRecord> getBook(int bookId)
            throws IOException, InterruptedException {

        return repository.get(bookId);
    }
}
