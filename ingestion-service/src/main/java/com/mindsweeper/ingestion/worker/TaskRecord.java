package com.mindsweeper.ingestion.worker;

public record TaskRecord(
        String taskId,
        int bookId,
        String workerId,
        String nodeId,
        String role,
        TaskState state,
        int attempt,
        String bodySha256,
        String message,
        long startedAt,
        long updatedAt
) {}
