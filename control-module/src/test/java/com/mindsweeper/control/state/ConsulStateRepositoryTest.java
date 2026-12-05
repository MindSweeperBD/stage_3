package com.mindsweeper.control.state;

import com.mindsweeper.control.PipelineState;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;

class ConsulStateRepositoryTest {

    private ConsulStateRepository repository;

    @BeforeEach
    void setUp() {

        repository = new ConsulStateRepository(
                new InMemoryVersionedStore()
        );
    }

    @Test
    void createsNewPipelineRecord() throws Exception {

        var result = repository.claim(123, "node-1");

        assertTrue(result.isPresent());

        var record = result.orElseThrow();

        assertEquals(123, record.bookId());
        assertEquals("node-1", record.owner());
        assertEquals(1, record.attempt());
        assertEquals(PipelineState.PENDING, record.state());
    }

    @Test
    void rejectsDuplicateClaim() throws Exception {

        assertTrue(
                repository.claim(123, "node-1").isPresent()
        );

        assertTrue(
                repository.claim(123, "node-2").isEmpty()
        );
    }

    @Test
    void acceptsValidTransition() throws Exception {

        var record = repository.claim(
                123, "node-1"
        ).orElseThrow();

        assertTrue(repository.transition(
                123,
                record.taskId(),
                record.attempt(),
                PipelineState.INGESTING,
                null
        ));

        assertEquals(
                PipelineState.INGESTING,
                repository.get(123).orElseThrow().state()
        );
    }

    @Test
    void rejectsInvalidTransition() throws Exception {

        var record = repository.claim(
                123, "node-1"
        ).orElseThrow();

        assertFalse(repository.transition(
                123,
                record.taskId(),
                record.attempt(),
                PipelineState.VERIFIED,
                null
        ));

        assertEquals(
                PipelineState.PENDING,
                repository.get(123).orElseThrow().state()
        );
    }

    @Test
    void rejectsDuplicateEvent() throws Exception {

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

        assertFalse(repository.transition(
                123,
                record.taskId(),
                record.attempt(),
                PipelineState.INGESTED,
                null
        ));
    }

    @Test
    void retriesFailedTask() throws Exception {

        var record = repository.claim(
                123, "node-1"
        ).orElseThrow();

        assertTrue(repository.transition(
                123,
                record.taskId(),
                1,
                PipelineState.FAILED,
                "Simulated failure"
        ));

        var retried = repository.retry(
                123, "node-2"
        ).orElseThrow();

        assertEquals(2, retried.attempt());
        assertEquals("node-2", retried.owner());
        assertNotEquals(record.taskId(), retried.taskId());        
        assertEquals(PipelineState.PENDING, retried.state());
        assertNull(retried.lastError());
    }

    @Test
    void rejectsEventFromPreviousAttempt() throws Exception {

        var record = repository.claim(
                123, "node-1"
        ).orElseThrow();

        repository.transition(
                123,
                record.taskId(),
                1,
                PipelineState.FAILED,
                "Simulated failure"
        );

        repository.retry(123, "node-2");

        assertFalse(repository.transition(
                123,
                record.taskId(),
                1,
                PipelineState.INGESTED,
                null
        ));
    }

    @Test
    void rejectsRetryOfActiveTask() throws Exception {

        repository.claim(123, "node-1");

        assertTrue(
                repository.retry(123, "node-2").isEmpty()
        );
    }

    
@Test
void acceptsEventsFromNewLogicalAttempt() throws Exception {

    var original = repository.claim(
            123, "node-1"
    ).orElseThrow();

    assertTrue(repository.transition(
            123,
            original.taskId(),
            1,
            PipelineState.FAILED,
            "Simulated worker failure"
    ));

    var retried = repository.retry(
            123, "node-2"
    ).orElseThrow();

    assertNotEquals(
            original.taskId(),
            retried.taskId()
    );

    assertEquals(2, retried.attempt());

    assertFalse(repository.transition(
            123,
            original.taskId(),
            1,
            PipelineState.INGESTED,
            null
    ));

    assertTrue(repository.transition(
            123,
            retried.taskId(),
            2,
            PipelineState.INGESTING,
            null
    ));

    assertTrue(repository.transition(
            123,
            retried.taskId(),
            2,
            PipelineState.INGESTED,
            null
    ));

    assertEquals(
            PipelineState.INGESTED,
            repository.get(123).orElseThrow().state()
    );
}


    @Test
    void onlyOneConcurrentClaimSucceeds() throws Exception {

        var sharedStore = new InMemoryVersionedStore();

        var coordinatorA =
                new ConsulStateRepository(sharedStore);

        var coordinatorB =
                new ConsulStateRepository(sharedStore);

        var executor = Executors.newFixedThreadPool(2);
        var start = new CountDownLatch(1);

        try {

            var first = executor.submit(() -> {
                start.await();

                return coordinatorA.claim(
                        123, "node-1"
                ).isPresent();
            });

            var second = executor.submit(() -> {
                start.await();

                return coordinatorB.claim(
                        123, "node-2"
                ).isPresent();
            });

            start.countDown();

            boolean a = first.get(5, TimeUnit.SECONDS);
            boolean b = second.get(5, TimeUnit.SECONDS);

            assertTrue(a ^ b);

            assertTrue(
                    coordinatorA.get(123).isPresent()
            );

        } finally {
            executor.shutdownNow();
        }
    }
}
