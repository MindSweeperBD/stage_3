package com.mindsweeper.control.messaging;

public record IngestionTaskMessage(
        String taskId,
        int bookId,
        int attempt,
        long timestamp
) {}
