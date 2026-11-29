package com.mindsweeper.ingestion.messaging;

import com.mindsweeper.ingestion.worker.WorkerContext;

public record ActiveMqConfig(
        String brokerUrl,
        String ingestionQueue,
        String indexingQueue,
        String eventsQueue,
        int maxRedeliveries,
        long initialRedeliveryDelayMs,
        String publicBaseUrl,
        boolean enabled
) {

    public static ActiveMqConfig fromEnvironment(
            WorkerContext workerContext,
            int port
    ) {
        String brokerUrl = System.getenv().getOrDefault(
                "ACTIVEMQ_URL",
                "tcp://localhost:61616"
        );
        String ingestionQueue = System.getenv().getOrDefault(
                "ACTIVEMQ_INGESTION_QUEUE",
                "ingestion.tasks"
        );
        String indexingQueue = System.getenv().getOrDefault(
                "ACTIVEMQ_INDEXING_QUEUE",
                "indexing.tasks"
        );
        String eventsQueue = System.getenv().getOrDefault(
                "ACTIVEMQ_EVENTS_QUEUE",
                "pipeline.events"
        );
        int maxRedeliveries = Integer.parseInt(
                System.getenv().getOrDefault("ACTIVEMQ_MAX_REDELIVERIES", "3")
        );
        long delayMs = Long.parseLong(
                System.getenv().getOrDefault(
                        "ACTIVEMQ_REDELIVERY_DELAY_MS",
                        "500"
                )
        );
        String defaultPublicUrl =
                "http://" + workerContext.nodeId() + ":" + port;
        String publicUrl = System.getenv().getOrDefault(
                "INGESTION_PUBLIC_URL",
                defaultPublicUrl
        );
        boolean enabled = Boolean.parseBoolean(
                System.getenv().getOrDefault("ACTIVEMQ_ENABLED", "true")
        );

        return new ActiveMqConfig(
                brokerUrl,
                ingestionQueue,
                indexingQueue,
                eventsQueue,
                maxRedeliveries,
                delayMs,
                publicUrl.endsWith("/")
                        ? publicUrl.substring(0, publicUrl.length() - 1)
                        : publicUrl,
                enabled
        );
    }
}
