
package com.mindsweeper.control.state;

import com.google.gson.Gson;
import com.mindsweeper.control.PipelineState;

import java.io.IOException;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;

public final class ConsulStateRepository {

    private static final int MAX_RETRIES = 10;
    private static final int MAX_PIPELINE_ATTEMPTS = 3;

    private final VersionedStore store;
    private final Gson gson = new Gson();

    public ConsulStateRepository(VersionedStore store) {

        this.store = Objects.requireNonNull(store);
    }

    public Optional<PipelineRecord> get(int bookId)
            throws IOException, InterruptedException {

        return store.read(bookId)
                .map(value -> gson.fromJson(
                        value.json(),
                        PipelineRecord.class
                ));
    }

    public Optional<PipelineRecord> claim(
            int bookId,
            String owner
    ) throws IOException, InterruptedException {

        PipelineRecord record = PipelineRecord.create(
                bookId,
                UUID.randomUUID().toString(),
                owner
        );

        boolean created = store.compareAndSet(
                bookId,
                0,
                gson.toJson(record)
        );

        return created
                ? Optional.of(record)
                : Optional.empty();
    }

    public boolean transition(
            int bookId,
            String taskId,
            int attempt,
            PipelineState next,
            String error
    ) throws IOException, InterruptedException {

        Objects.requireNonNull(taskId);
        Objects.requireNonNull(next);

        for (int i = 0; i < MAX_RETRIES; i++) {

            var current = store.read(bookId);

            if (current.isEmpty()) {
                return false;
            }

            var versioned = current.get();

            PipelineRecord record = gson.fromJson(
                    versioned.json(),
                    PipelineRecord.class
            );

            if (!record.taskId().equals(taskId)
                    || record.attempt() != attempt) {

                return false;
            }

            if (!PipelineTransitions.isAllowed(
                    record.state(),
                    next
            )) {

                return false;
            }

            PipelineRecord updated = record.transition(
                    next,
                    next == PipelineState.FAILED
                            ? error
                            : null
            );

            if (store.compareAndSet(
                    bookId,
                    versioned.version(),
                    gson.toJson(updated)
            )) {

                return true;
            }
        }

        throw new IOException(
                "Too many concurrent state updates for book "
                        + bookId
        );
    }

    public Optional<PipelineRecord> retry(
            int bookId,
            String newOwner
    ) throws IOException, InterruptedException {

        var current = get(bookId);

        if (current.isEmpty()) {
            return Optional.empty();
        }

        return retry(
                bookId,
                current.get().taskId(),
                newOwner
        );
    }

    public Optional<PipelineRecord> retry(
            int bookId,
            String expectedTaskId,
            String newOwner
    ) throws IOException, InterruptedException {

        Objects.requireNonNull(expectedTaskId);
        Objects.requireNonNull(newOwner);

        for (int i = 0; i < MAX_RETRIES; i++) {

            var current = store.read(bookId);

            if (current.isEmpty()) {
                return Optional.empty();
            }

            var versioned = current.get();

            PipelineRecord record = gson.fromJson(
                    versioned.json(),
                    PipelineRecord.class
            );

            if (!record.taskId().equals(expectedTaskId)
                    || record.state() != PipelineState.FAILED
                    || record.attempt() >= MAX_PIPELINE_ATTEMPTS) {

                return Optional.empty();
            }

            PipelineRecord updated =
                    record.retry(newOwner);

            if (store.compareAndSet(
                    bookId,
                    versioned.version(),
                    gson.toJson(updated)
            )) {

                return Optional.of(updated);
            }
        }

        throw new IOException(
                "Unable to retry book " + bookId
                        + " due to concurrent updates"
        );
    }

    public boolean markTerminalFailure(
            int bookId,
            String taskId,
            String stage,
            String error
    ) throws IOException, InterruptedException {

        Objects.requireNonNull(taskId);
        Objects.requireNonNull(stage);

        for (int i = 0; i < MAX_RETRIES; i++) {

            var current = store.read(bookId);

            if (current.isEmpty()) {
                return false;
            }

            var versioned = current.get();

            PipelineRecord record = gson.fromJson(
                    versioned.json(),
                    PipelineRecord.class
            );

            if (!record.taskId().equals(taskId)) {

                return false;
            }

            boolean validStage = switch (stage) {

                case "INGESTION" ->
                        record.state() == PipelineState.PENDING
                        || record.state() == PipelineState.INGESTING;

                case "INDEXING" ->
                        record.state() == PipelineState.PENDING
                        || record.state() == PipelineState.INGESTING
                        || record.state() == PipelineState.INGESTED
                        || record.state() == PipelineState.INDEXING;

                default -> false;
            };

            if (!validStage) {

                return false;
            }

            PipelineRecord updated = record.transition(
                    PipelineState.FAILED,
                    error
            );

            if (store.compareAndSet(
                    bookId,
                    versioned.version(),
                    gson.toJson(updated)
            )) {

                return true;
            }
        }

        throw new IOException(
                "Unable to register terminal failure for book "
                        + bookId
        );
    }

    public Optional<PipelineRecord> reservePublication(
            int bookId,
            String publisherId,
            long leaseDurationMs
    ) throws IOException, InterruptedException {

        Objects.requireNonNull(publisherId);

        if (publisherId.isBlank()
                || leaseDurationMs <= 0) {

            throw new IllegalArgumentException(
                    "Invalid publication reservation"
            );
        }

        for (int i = 0; i < MAX_RETRIES; i++) {

            var current = store.read(bookId);

            if (current.isEmpty()) {

                return Optional.empty();
            }

            var versioned = current.get();

            PipelineRecord record = gson.fromJson(
                    versioned.json(),
                    PipelineRecord.class
            );

            if (record.state() != PipelineState.PENDING) {

                return Optional.empty();
            }

            if (record.publicationState()
                    == PublicationState.PUBLISHED) {

                return Optional.empty();
            }

            long now = System.currentTimeMillis();

            if (record.publicationState()
                    == PublicationState.PUBLISHING
                    && record.publicationLeaseUntil() > now) {

                return Optional.empty();
            }

            PipelineRecord updated =
                    record.reservePublication(
                            publisherId,
                            now + leaseDurationMs
                    );

            if (store.compareAndSet(
                    bookId,
                    versioned.version(),
                    gson.toJson(updated)
            )) {

                return Optional.of(updated);
            }
        }

        throw new IOException(
                "Unable to reserve publication for book "
                        + bookId
        );
    }

    public boolean markPublished(
            int bookId,
            String taskId,
            int attempt,
            String publisherId
    ) throws IOException, InterruptedException {

        for (int i = 0; i < MAX_RETRIES; i++) {

            var current = store.read(bookId);

            if (current.isEmpty()) {

                return false;
            }

            var versioned = current.get();

            PipelineRecord record = gson.fromJson(
                    versioned.json(),
                    PipelineRecord.class
            );

            if (!record.taskId().equals(taskId)
                    || record.attempt() != attempt) {

                return false;
            }

            if (record.publicationState()
                    == PublicationState.PUBLISHED) {

                return true;
            }

            if (record.publicationState()
                    != PublicationState.PUBLISHING
                    || !Objects.equals(
                            record.publisher(),
                            publisherId
                    )) {

                return false;
            }

            PipelineRecord updated =
                    record.markPublished();

            if (store.compareAndSet(
                    bookId,
                    versioned.version(),
                    gson.toJson(updated)
            )) {

                return true;
            }
        }

        throw new IOException(
                "Unable to confirm publication for book "
                        + bookId
        );
    }

    public List<Integer> listBookIds()
            throws IOException, InterruptedException {

        return store.listBookIds();
    }
}
