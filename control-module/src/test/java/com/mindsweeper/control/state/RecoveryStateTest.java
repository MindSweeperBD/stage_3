package com.mindsweeper.control.state;

import com.mindsweeper.control.PipelineState;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;

class RecoveryStateTest {

    private ConsulStateRepository repository;

    @BeforeEach
    void setUp() {

        repository = new ConsulStateRepository(
                new InMemoryVersionedStore()
        );
    }

    @Test
    void registersTerminalIngestionFailure()
            throws Exception {

        var record = repository.claim(
                123, "node-1"
        ).orElseThrow();

        assertTrue(repository.markTerminalFailure(
                123,
                record.taskId(),
                "INGESTION",
                "Redelivery exhausted"
        ));

        var failed = repository.get(123).orElseThrow();

        assertEquals(
                PipelineState.FAILED,
                failed.state()
        );

        assertEquals(
                "Redelivery exhausted",
                failed.lastError()
        );
    }

    @Test
    void registersTerminalIndexingFailure()
            throws Exception {

        var record = repository.claim(
                123, "node-1"
        ).orElseThrow();

        assertTrue(repository.transition(
                123,
                record.taskId(),
                record.attempt(),
                PipelineState.INGESTED,
                null
        ));

        assertTrue(repository.markTerminalFailure(
                123,
                record.taskId(),
                "INDEXING",
                "Indexing retries exhausted"
        ));

        assertEquals(
                PipelineState.FAILED,
                repository.get(123).orElseThrow().state()
        );
    }

    @Test
    void rejectsLateIngestionFailure()
            throws Exception {

        var record = repository.claim(
                123, "node-1"
        ).orElseThrow();

        assertTrue(repository.transition(
                123,
                record.taskId(),
                record.attempt(),
                PipelineState.INGESTED,
                null
        ));

        assertFalse(repository.markTerminalFailure(
                123,
                record.taskId(),
                "INGESTION",
                "Late failure"
        ));

        assertEquals(
                PipelineState.INGESTED,
                repository.get(123).orElseThrow().state()
        );
    }

    @Test
    void rejectsLateIndexingFailure()
            throws Exception {

        var record = repository.claim(
                123, "node-1"
        ).orElseThrow();

        assertTrue(repository.transition(
                123,
                record.taskId(),
                record.attempt(),
                PipelineState.INGESTED,
                null
        ));

        assertTrue(repository.transition(
                123,
                record.taskId(),
                record.attempt(),
                PipelineState.INDEXED,
                null
        ));

        assertFalse(repository.markTerminalFailure(
                123,
                record.taskId(),
                "INDEXING",
                "Late indexing failure"
        ));

        assertEquals(
                PipelineState.INDEXED,
                repository.get(123).orElseThrow().state()
        );
    }

    @Test
    void retryCreatesNewTaskIdentity()
            throws Exception {

        var original = repository.claim(
                123, "node-1"
        ).orElseThrow();

        assertTrue(repository.markTerminalFailure(
                123,
                original.taskId(),
                "INGESTION",
                "Failure"
        ));

        var retried = repository.retry(
                123, "node-2"
        ).orElseThrow();

        assertNotEquals(
                original.taskId(),
                retried.taskId()
        );

        assertEquals(2, retried.attempt());

        assertEquals("node-2", retried.owner());

        assertEquals(
                PipelineState.PENDING,
                retried.state()
        );

        assertEquals(
                PublicationState.UNPUBLISHED,
                retried.publicationState()
        );

        assertNull(retried.lastError());

        assertEquals(
                original.createdAt(),
                retried.createdAt()
        );
    }

    @Test
    void rejectsTerminalFailureFromPreviousAttempt()
            throws Exception {

        var original = repository.claim(
                123, "node-1"
        ).orElseThrow();

        assertTrue(repository.markTerminalFailure(
                123,
                original.taskId(),
                "INGESTION",
                "Failure"
        ));

        var retried = repository.retry(
                123, "node-2"
        ).orElseThrow();

        assertFalse(repository.markTerminalFailure(
                123,
                original.taskId(),
                "INGESTION",
                "Stale failure"
        ));

        var current = repository.get(123).orElseThrow();

        assertEquals(
                retried.taskId(),
                current.taskId()
        );

        assertEquals(
                PipelineState.PENDING,
                current.state()
        );
    }

    @Test
    void rejectsCompletionFromPreviousAttempt()
            throws Exception {

        var original = repository.claim(
                123, "node-1"
        ).orElseThrow();

        assertTrue(repository.markTerminalFailure(
                123,
                original.taskId(),
                "INGESTION",
                "Failure"
        ));

        var retried = repository.retry(
                123, "node-2"
        ).orElseThrow();

        assertFalse(repository.transition(
                123,
                original.taskId(),
                original.attempt(),
                PipelineState.INGESTED,
                null
        ));

        assertTrue(repository.transition(
                123,
                retried.taskId(),
                retried.attempt(),
                PipelineState.INGESTED,
                null
        ));
    }

    @Test
    void enforcesMaximumPipelineAttempts()
            throws Exception {

        var record = repository.claim(
                123, "node-1"
        ).orElseThrow();

        for (int attempt = 1; attempt <= 3; attempt++) {

            assertEquals(attempt, record.attempt());

            assertTrue(repository.markTerminalFailure(
                    123,
                    record.taskId(),
                    "INGESTION",
                    "Failure " + attempt
            ));

            if (attempt < 3) {

                record = repository.retry(
                        123,
                        "node-" + (attempt + 1)
                ).orElseThrow();
            }
        }

        assertTrue(repository.retry(
                123, "node-4"
        ).isEmpty());

        var current = repository.get(123).orElseThrow();

        assertEquals(3, current.attempt());

        assertEquals(
                PipelineState.FAILED,
                current.state()
        );
    }

    @Test
    void rejectsDuplicateTerminalFailure()
            throws Exception {

        var record = repository.claim(
                123, "node-1"
        ).orElseThrow();

        assertTrue(repository.markTerminalFailure(
                123,
                record.taskId(),
                "INGESTION",
                "Original failure"
        ));

        assertFalse(repository.markTerminalFailure(
                123,
                record.taskId(),
                "INGESTION",
                "Duplicate failure"
        ));

        assertEquals(
                "Original failure",
                repository.get(123)
                        .orElseThrow()
                        .lastError()
        );
    }

    @Test
    void onlyOneConcurrentRetrySucceeds()
            throws Exception {

        var store = new InMemoryVersionedStore();

        var repositoryA =
                new ConsulStateRepository(store);

        var repositoryB =
                new ConsulStateRepository(store);

        var original = repositoryA.claim(
                123, "node-1"
        ).orElseThrow();

        assertTrue(repositoryA.markTerminalFailure(
                123,
                original.taskId(),
                "INGESTION",
                "Failure"
        ));

        var executor = Executors.newFixedThreadPool(2);

        var start = new CountDownLatch(1);

        try {

            var first = executor.submit(() -> {

                start.await();

                return repositoryA.retry(
                        123, "node-2"
                ).isPresent();
            });

            var second = executor.submit(() -> {

                start.await();

                return repositoryB.retry(
                        123, "node-3"
                ).isPresent();
            });

            start.countDown();

            boolean a = first.get(
                    5, TimeUnit.SECONDS
            );

            boolean b = second.get(
                    5, TimeUnit.SECONDS
            );

            assertTrue(a ^ b);

            assertEquals(
                    2,
                    repositoryA.get(123)
                            .orElseThrow()
                            .attempt()
            );

        } finally {

            executor.shutdownNow();
        }
    }

    @Test
    void rejectsFailureForUnknownBook()
            throws Exception {

        assertFalse(repository.markTerminalFailure(
                999,
                "unknown-task",
                "INGESTION",
                "Failure"
        ));
    }

    @Test
    void rejectsUnknownFailureStage()
            throws Exception {

        var record = repository.claim(
                123, "node-1"
        ).orElseThrow();

        assertFalse(repository.markTerminalFailure(
                123,
                record.taskId(),
                "UNKNOWN",
                "Failure"
        ));
    }
}
