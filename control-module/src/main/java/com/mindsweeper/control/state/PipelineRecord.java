package com.mindsweeper.control.state;

import com.mindsweeper.control.PipelineState;

import java.util.Objects;
import java.util.UUID;

public record PipelineRecord(
        int bookId,
        String taskId,
        PipelineState state,
        String owner,
        int attempt,
        long createdAt,
        long updatedAt,
        String lastError,
        PublicationState publicationState,
        String publisher,
        long publicationLeaseUntil
) {

    public PipelineRecord {

        if (bookId <= 0) {
            throw new IllegalArgumentException(
                    "Book ID must be positive"
            );
        }

        Objects.requireNonNull(taskId);
        Objects.requireNonNull(state);
        Objects.requireNonNull(owner);

        if (taskId.isBlank() || owner.isBlank()) {
            throw new IllegalArgumentException(
                    "Task ID and owner cannot be empty"
            );
        }

        if (attempt < 1) {
            throw new IllegalArgumentException(
                    "Attempt must be positive"
            );
        }

        if (publicationState == null) {
            publicationState = PublicationState.UNPUBLISHED;
        }
    }

    public static PipelineRecord create(
            int bookId,
            String taskId,
            String owner
    ) {

        long now = System.currentTimeMillis();

        return new PipelineRecord(
                bookId,
                taskId,
                PipelineState.PENDING,
                owner,
                1,
                now,
                now,
                null,
                PublicationState.UNPUBLISHED,
                null,
                0
        );
    }

    public PipelineRecord transition(
            PipelineState next,
            String error
    ) {

        return new PipelineRecord(
                bookId,
                taskId,
                next,
                owner,
                attempt,
                createdAt,
                System.currentTimeMillis(),
                error,
                publicationState,
                publisher,
                publicationLeaseUntil
        );
    }

    public PipelineRecord retry(String newOwner) {

        if (state != PipelineState.FAILED) {
            throw new IllegalStateException(
                    "Only failed tasks can be retried"
            );
        }

        return new PipelineRecord(
                bookId,
                UUID.randomUUID().toString(),
                PipelineState.PENDING,
                newOwner,
                attempt + 1,
                createdAt,
                System.currentTimeMillis(),
                null,
                PublicationState.UNPUBLISHED,
                null,
                0
        );
    }

    public PipelineRecord reservePublication(
            String publisherId,
            long leaseUntil
    ) {

        return new PipelineRecord(
                bookId,
                taskId,
                state,
                owner,
                attempt,
                createdAt,
                System.currentTimeMillis(),
                lastError,
                PublicationState.PUBLISHING,
                publisherId,
                leaseUntil
        );
    }

    public PipelineRecord markPublished() {

        return new PipelineRecord(
                bookId,
                taskId,
                state,
                owner,
                attempt,
                createdAt,
                System.currentTimeMillis(),
                lastError,
                PublicationState.PUBLISHED,
                null,
                0
        );
    }
}
