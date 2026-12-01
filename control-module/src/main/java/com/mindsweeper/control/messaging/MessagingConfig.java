package com.mindsweeper.control.messaging;

public record MessagingConfig(
        String brokerUrl,
        String ingestionQueue,
        String eventsQueue,
        int maxRedeliveries,
        long redeliveryDelayMs
) {

    public static MessagingConfig fromEnvironment() {

        return new MessagingConfig(
                System.getenv().getOrDefault(
                        "ACTIVEMQ_URL",
                        "tcp://localhost:61616"
                ),
                System.getenv().getOrDefault(
                        "ACTIVEMQ_INGESTION_QUEUE",
                        "ingestion.tasks"
                ),
                System.getenv().getOrDefault(
                        "ACTIVEMQ_EVENTS_QUEUE",
                        "pipeline.events"
                ),
                Integer.parseInt(
                        System.getenv().getOrDefault(
                                "ACTIVEMQ_MAX_REDELIVERIES",
                                "3"
                        )
                ),
                Long.parseLong(
                        System.getenv().getOrDefault(
                                "ACTIVEMQ_REDELIVERY_DELAY_MS",
                                "500"
                        )
                )
        );
    }
}
