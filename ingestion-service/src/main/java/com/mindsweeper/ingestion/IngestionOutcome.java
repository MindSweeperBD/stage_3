package com.mindsweeper.ingestion;

import com.mindsweeper.ingestion.storage.BookManifest;

public record IngestionOutcome(
        String taskId,
        int bookId,
        String status,
        String workerId,
        String nodeId,
        String path,
        BookManifest manifest,
        int replicatedPeers
) {}
