package com.mindsweeper.ingestion.messaging;

public record IngestionTaskMessage(
        String taskId,
        int bookId,
        int attempt,
        long timestamp
) {}
