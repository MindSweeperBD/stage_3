package com.mindsweeper.ingestion.messaging;

import com.mindsweeper.ingestion.worker.WorkerContext;

import java.util.Map;
import java.util.Objects;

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
        return from(System.getenv(), workerContext, port);
    }

    public static ActiveMqConfig from(
            Map<String, String> env,
            WorkerContext workerContext,
            int port
    ) {
        Objects.requireNonNull(env);
        Objects.requireNonNull(workerContext);

        String brokerUrl = env.getOrDefault(
                "ACTIVEMQ_URL",
                "tcp://localhost:61616"
        );
        String ingestionQueue = env.getOrDefault(
                "ACTIVEMQ_INGESTION_QUEUE",
                "ingestion.tasks"
        );
        String indexingQueue = env.getOrDefault(
                "ACTIVEMQ_INDEXING_QUEUE",
                "indexing.tasks"
        );
        String eventsQueue = env.getOrDefault(
                "ACTIVEMQ_EVENTS_QUEUE",
                "pipeline.events"
        );
        int maxRedeliveries = Integer.parseInt(
                env.getOrDefault("ACTIVEMQ_MAX_REDELIVERIES", "3")
        );
        long delayMs = Long.parseLong(
                env.getOrDefault(
                        "ACTIVEMQ_REDELIVERY_DELAY_MS",
                        "500"
                )
        );
        String advertisedHost = env.get("INGESTION_ADVERTISE_HOST");
        String defaultHost = (advertisedHost == null || advertisedHost.isBlank())
                ? workerContext.nodeId()
                : advertisedHost.strip();
        String defaultPublicUrl = "http://" + defaultHost + ":" + port;
        String rawPublicUrl = env.get("INGESTION_PUBLIC_URL");
        String publicUrl = (rawPublicUrl == null || rawPublicUrl.isBlank())
                ? defaultPublicUrl
                : rawPublicUrl.strip();
        boolean enabled = Boolean.parseBoolean(
                env.getOrDefault("ACTIVEMQ_ENABLED", "true")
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
