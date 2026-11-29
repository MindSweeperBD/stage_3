package com.mindsweeper.ingestion.storage;

public record BookBundle(
        int bookId,
        String header,
        String body,
        BookManifest manifest
) {}
