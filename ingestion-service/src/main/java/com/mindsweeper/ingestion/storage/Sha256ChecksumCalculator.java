package com.mindsweeper.ingestion.storage;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;

public class Sha256ChecksumCalculator implements ChecksumCalculator {

    private static final String ALGORITHM = "SHA-256";

    @Override
    public String compute(String content) {
        if (content == null) {
            throw new IllegalArgumentException("Content cannot be null");
        }

        try {
            MessageDigest digest = MessageDigest.getInstance(ALGORITHM);
            byte[] hash = digest.digest(content.getBytes(StandardCharsets.UTF_8));
            return HexFormat.of().formatHex(hash);
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-256 algorithm not available", e);
        }
    }
}
