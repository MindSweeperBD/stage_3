package com.mindsweeper.ingestion.messaging;

public interface MessagingGateway {

    String enqueueIngestionTask(int bookId);

    void publishPipelineEvent(PipelineEventMessage event);

    void publishIndexingReady(PipelineEventMessage indexingTask);

    boolean isConnected();

    boolean isConsuming();
}
