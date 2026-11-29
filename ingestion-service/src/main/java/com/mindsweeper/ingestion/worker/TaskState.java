package com.mindsweeper.ingestion.worker;

public enum TaskState {
    CLAIMED,
    DOWNLOADING,
    COMPLETED,
    ALREADY_DOWNLOADED,
    REPLICATED,
    FAILED
}
