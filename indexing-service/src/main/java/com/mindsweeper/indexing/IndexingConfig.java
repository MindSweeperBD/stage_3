package com.mindsweeper.indexing;

import java.nio.file.Path;
import java.util.Arrays;
import java.util.List;

public final class IndexingConfig {

    private final String nodeId;
    private final int port;
    private final Path datalakePath;
    private final Path datamartPath;

    private final String activeMqUrl;
    private final String indexingQueue;
    private final boolean activeMqEnabled;

    private final String ingestionBaseUrl;

    private final List<String> indexingPeerUrls;

    public IndexingConfig() {
        this.nodeId = environmentValue("NODE_ID", "indexer-local");

        this.port = positiveIntEnvironment("INDEXING_PORT", 7002);

        this.datalakePath = Path.of(
                environmentValue("DATALAKE_PATH", "book_datalake")
        );

        this.datamartPath = Path.of(
                environmentValue("DATAMART_PATH", "book_datamart")
        );

        this.activeMqUrl = environmentValue(
                "ACTIVEMQ_URL",
                "tcp://localhost:61616"
        );

        this.indexingQueue = environmentValue(
                "ACTIVEMQ_INDEXING_QUEUE",
                "indexing.tasks"
        );

        this.activeMqEnabled = Boolean.parseBoolean(
                environmentValue("ACTIVEMQ_ENABLED", "true")
        );

        this.ingestionBaseUrl = environmentValue(
                "INGESTION_BASE_URL",
                "http://localhost:7001"
        );

        this.indexingPeerUrls = environmentList("INDEXING_PEER_URLS");
    }

    private static String environmentValue(
            String name,
            String defaultValue
    ) {
        String value = System.getenv(name);

        if (value == null || value.isBlank()) {
            return defaultValue;
        }

        return value.strip();
    }

    private static List<String> environmentList(String name) {
        String value = System.getenv(name);

        if (value == null || value.isBlank()) {
            return List.of();
        }

        return Arrays.stream(value.split(","))
                .map(String::strip)
                .filter(peer -> !peer.isBlank())
                .map(peer -> peer.replaceAll("/+$", ""))
                .distinct()
                .toList();
    }

    private static int positiveIntEnvironment(
            String name,
            int defaultValue
    ) {
        String value = System.getenv(name);

        if (value == null || value.isBlank()) {
            return defaultValue;
        }

        try {
            int parsed = Integer.parseInt(value);

            if (parsed > 0 && parsed <= 65535) {
                return parsed;
            }
        } catch (NumberFormatException ignored) {
        }

        throw new IllegalArgumentException(
                name + " must be a valid port between 1 and 65535"
        );
    }

    public String nodeId() {
        return nodeId;
    }

    public int port() {
        return port;
    }

    public Path datalakePath() {
        return datalakePath;
    }

    public Path datamartPath() {
        return datamartPath;
    }

    public String activeMqUrl() {
        return activeMqUrl;
    }

    public String indexingQueue() {
        return indexingQueue;
    }

    public boolean activeMqEnabled() {
        return activeMqEnabled;
    }

    public String ingestionBaseUrl() {
        return ingestionBaseUrl;
    }

    public List<String> indexingPeerUrls() {
        return indexingPeerUrls;
    }
}
