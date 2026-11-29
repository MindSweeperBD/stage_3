package com.mindsweeper.ingestion.storage;

public interface ChecksumCalculator {

    String compute(String content);
}
