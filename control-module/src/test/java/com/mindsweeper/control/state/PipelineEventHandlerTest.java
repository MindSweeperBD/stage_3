package com.mindsweeper.control.state;

import com.mindsweeper.control.PipelineState;
import com.mindsweeper.control.messaging.PipelineEventHandler;
import com.mindsweeper.control.messaging.PipelineEventMessage;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

class PipelineEventHandlerTest {

    private ConsulStateRepository repository;
    private PipelineEventHandler handler;
    private PipelineRecord record;

    @BeforeEach
    void setUp() throws Exception {

        repository = new ConsulStateRepository(
                new InMemoryVersionedStore()
        );

        handler = new PipelineEventHandler(repository);

        record = repository.claim(
                123,
                "control-node-1"
        ).orElseThrow();
    }

    private PipelineEventMessage event(
            String taskId,
            String stage,
            String status,
            int attempt
    ) {

        return new PipelineEventMessage(
                taskId,
                123,
                stage,
                status,
                "worker-1",
                "node-1",
                attempt,
                null,
                null,
                null,
                "Test event",
                System.currentTimeMillis()
        );
    }

    @Test
    void processesClaimedEvent() throws Exception {

        assertTrue(handler.handle(event(
                record.taskId(),
                "INGESTION",
                "CLAIMED",
                1
        )));

        assertEquals(
                PipelineState.INGESTING,
                repository.get(123).orElseThrow().state()
        );
    }

    @Test
    void processesIngestionCompletion() throws Exception {

        assertTrue(handler.handle(event(
                record.taskId(),
                "INGESTION",
                "INGESTED",
                1
        )));

        assertEquals(
                PipelineState.INGESTED,
                repository.get(123).orElseThrow().state()
        );
    }

    @Test
    void ignoresDuplicateEvents() throws Exception {

        var completed = event(
                record.taskId(),
                "INGESTION",
                "INGESTED",
                1
        );

        assertTrue(handler.handle(completed));
        assertFalse(handler.handle(completed));
    }

    @Test
    void ignoresUnrelatedTask() throws Exception {

        assertFalse(handler.handle(event(
                "unrelated-task",
                "INGESTION",
                "INGESTED",
                1
        )));

        assertEquals(
                PipelineState.PENDING,
                repository.get(123).orElseThrow().state()
        );
    }

    @Test
    void doesNotFailPipelineOnWorkerFailure()
            throws Exception {

        handler.handle(event(
                record.taskId(),
                "INGESTION",
                "CLAIMED",
                1
        ));

        assertFalse(handler.handle(event(
                record.taskId(),
                "INGESTION",
                "FAILED",
                1
        )));

        assertEquals(
                PipelineState.INGESTING,
                repository.get(123).orElseThrow().state()
        );
    }

    @Test
    void acceptsCompletionAfterBrokerRedelivery()
            throws Exception {

        handler.handle(event(
                record.taskId(),
                "INGESTION",
                "FAILED",
                1
        ));

        assertTrue(handler.handle(event(
                record.taskId(),
                "INGESTION",
                "INGESTED",
                2
        )));

        assertEquals(
                PipelineState.INGESTED,
                repository.get(123).orElseThrow().state()
        );
    }

    @Test
    void processesIndexingCompletion()
            throws Exception {

        handler.handle(event(
                record.taskId(),
                "INGESTION",
                "INGESTED",
                1
        ));

        assertTrue(handler.handle(event(
                record.taskId(),
                "INDEXING",
                "INDEXED",
                1
        )));

        assertEquals(
                PipelineState.INDEXED,
                repository.get(123).orElseThrow().state()
        );
    }

    @Test
    void handlesOutOfOrderIndexingCompletion()
            throws Exception {

        assertTrue(handler.handle(event(
                record.taskId(),
                "INDEXING",
                "INDEXED",
                1
        )));

        assertEquals(
                PipelineState.INDEXED,
                repository.get(123).orElseThrow().state()
        );
    }

    @Test
    void preventsStateRegression() throws Exception {

        handler.handle(event(
                record.taskId(),
                "INDEXING",
                "INDEXED",
                1
        ));

        assertFalse(handler.handle(event(
                record.taskId(),
                "INGESTION",
                "INGESTED",
                1
        )));

        assertEquals(
                PipelineState.INDEXED,
                repository.get(123).orElseThrow().state()
        );
    }
}
