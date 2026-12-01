package com.mindsweeper.control.state;

import com.mindsweeper.control.PipelineState;

import java.util.Objects;

public record PipelineRecord(
        int bookId,
        String taskId,
        PipelineState state,
        String owner,
        int attempt,
        long createdAt,
        long updatedAt,
        String lastError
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
                null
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
                error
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
                taskId,
                PipelineState.PENDING,
                newOwner,
                attempt + 1,
                createdAt,
                System.currentTimeMillis(),
                null
        );
    }
}
