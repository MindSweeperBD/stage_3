package com.mindsweeper.ingestion.messaging;

public record PipelineEventMessage(
        String taskId,
        int bookId,
        String stage,
        String status,
        String workerId,
        String nodeId,
        int attempt,
        String headerSha256,
        String bodySha256,
        String bundleUrl,
        String message,
        long timestamp
) {}
