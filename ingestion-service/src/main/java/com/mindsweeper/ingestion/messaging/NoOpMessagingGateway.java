package com.mindsweeper.ingestion.messaging;

import java.util.UUID;

public class NoOpMessagingGateway implements MessagingGateway {

    @Override
    public String enqueueIngestionTask(int bookId) {
        return "noop-task-" + bookId + "-" + UUID.randomUUID();
    }

    @Override
    public void publishPipelineEvent(PipelineEventMessage event) {
    }

    @Override
    public void publishIndexingReady(PipelineEventMessage indexingTask) {
    }

    @Override
    public boolean isConnected() {
        return false;
    }

    @Override
    public boolean isConsuming() {
        return false;
    }
}
