package com.mindsweeper.control.messaging;

import com.mindsweeper.control.PipelineState;
import com.mindsweeper.control.state.ConsulStateRepository;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.util.Objects;

public final class PipelineEventHandler {

    private static final Logger LOG =
            LoggerFactory.getLogger(
                    PipelineEventHandler.class
            );

    private final ConsulStateRepository repository;

    public PipelineEventHandler(
            ConsulStateRepository repository
    ) {

        this.repository =
                Objects.requireNonNull(repository);
    }

    public boolean handle(PipelineEventMessage event)
            throws IOException, InterruptedException {

        if (event == null
                || event.bookId() <= 0
                || event.taskId() == null
                || event.taskId().isBlank()
                || event.stage() == null
                || event.status() == null) {

            return false;
        }

        var current = repository.get(event.bookId());

        if (current.isEmpty()) {

            LOG.warn(
                    "Unknown pipeline: book={}, task={}",
                    event.bookId(),
                    event.taskId()
            );

            return false;
        }

        var record = current.orElseThrow();

        if (!record.taskId().equals(event.taskId())) {

            LOG.warn(
                    "Ignoring unrelated task: book={}, task={}",
                    event.bookId(),
                    event.taskId()
            );

            return false;
        }

        
        if (record.attempt() != 1) {

            LOG.warn(
                    "Pipeline retry contract not yet supported: {}",
                    record.taskId()
            );

            return false;
        }

        if ("FAILED".equals(event.status())) {

            LOG.warn(
                    "Worker failure: task={}, stage={}, "
                            + "deliveryAttempt={}, error={}",
                    event.taskId(),
                    event.stage(),
                    event.attempt(),
                    event.message()
            );

            // The broker may automatically redeliver the task.
            // Do not mark the entire pipeline as failed yet.
            return false;
        }

        PipelineState next = resolveState(event);

        if (next == null) {
            return false;
        }

        
        if (next == PipelineState.INDEXED
                || next == PipelineState.INDEXING) {

            repository.transition(
                    event.bookId(),
                    event.taskId(),
                    record.attempt(),
                    PipelineState.INGESTED,
                    null
            );
        }

        boolean updated = repository.transition(
                event.bookId(),
                event.taskId(),
                record.attempt(),
                next,
                null
        );

        LOG.info(
                "Pipeline event: book={}, task={}, stage={}, "
                        + "status={}, worker={}, node={}, applied={}",
                event.bookId(),
                event.taskId(),
                event.stage(),
                event.status(),
                event.workerId(),
                event.nodeId(),
                updated
        );

        return updated;
    }

    private PipelineState resolveState(
            PipelineEventMessage event
    ) {

        return switch (event.stage()) {

            case "INGESTION" -> switch (event.status()) {

                case "CLAIMED" ->
                        PipelineState.INGESTING;

                case "INGESTED" ->
                        PipelineState.INGESTED;

                default -> null;
            };

            case "INDEXING" -> switch (event.status()) {

                case "CLAIMED", "INDEXING" ->
                        PipelineState.INDEXING;

                case "INDEXED" ->
                        PipelineState.INDEXED;

                default -> null;
            };

            default -> null;
        };
    }
}
