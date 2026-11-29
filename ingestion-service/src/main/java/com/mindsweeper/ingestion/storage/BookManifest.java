package com.mindsweeper.ingestion.storage;

public record BookManifest(
        int bookId,
        String headerSha256,
        String bodySha256,
        long headerBytes,
        long bodyBytes,
        long createdAt
) {}
