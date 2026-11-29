package com.mindsweeper.ingestion.storage;

public record IntegrityResult(
        int bookId,
        boolean valid,
        String status,
        String expectedHeaderSha256,
        String actualHeaderSha256,
        String expectedBodySha256,
        String actualBodySha256
) {}
