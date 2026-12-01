
package com.mindsweeper.control.state;

import com.mindsweeper.control.DistributedPipelineCoordinator;
import com.mindsweeper.control.PipelineState;
import com.mindsweeper.control.PublicationRecoveryService;
import com.mindsweeper.control.messaging.IngestionTaskMessage;
import com.mindsweeper.control.messaging.TaskPublisher;

import jakarta.jms.JMSException;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;

class DistributedPipelineCoordinatorTest {

    private ConsulStateRepository repository;

    private List<IngestionTaskMessage> messages;

    private DistributedPipelineCoordinator coordinator;

    @BeforeEach
    void setUp() {

        repository = new ConsulStateRepository(
                new InMemoryVersionedStore()
        );

        messages = new CopyOnWriteArrayList<>();

        TaskPublisher publisher = messages::add;

        coordinator = new DistributedPipelineCoordinator(
                repository,
                publisher,
                "control-node-1"
        );
    }

    @Test
    void submitsNewBook() throws Exception {

        var record = coordinator.submitBook(123);

        assertEquals(123, record.bookId());

        assertEquals(
                PipelineState.PENDING,
                record.state()
        );

        assertEquals(
                PublicationState.PUBLISHED,
                record.publicationState()
        );

        assertEquals(1, messages.size());

        assertEquals(
                record.taskId(),
                messages.get(0).taskId()
        );
    }

    @Test
    void doesNotPublishCompletedSubmissionTwice()
            throws Exception {

        var first = coordinator.submitBook(123);

        var second = coordinator.submitBook(123);

        assertEquals(
                first.taskId(),
                second.taskId()
        );

        assertEquals(1, messages.size());
    }

    @Test
    void onlyOneConcurrentPublisherSucceeds()
            throws Exception {

        var secondCoordinator =
                new DistributedPipelineCoordinator(
                        repository,
                        messages::add,
                        "control-node-2"
                );

        var executor = Executors.newFixedThreadPool(2);

        var start = new CountDownLatch(1);

        try {

            var first = executor.submit(() -> {

                start.await();

                return coordinator.submitBook(123);
            });

            var second = executor.submit(() -> {

                start.await();

                return secondCoordinator.submitBook(123);
            });

            start.countDown();

            var a = first.get(5, TimeUnit.SECONDS);

            var b = second.get(5, TimeUnit.SECONDS);

            assertEquals(a.taskId(), b.taskId());

            assertEquals(1, messages.size());

        } finally {

            executor.shutdownNow();
        }
    }

    @Test
    void doesNotStealActivePublicationReservation()
            throws Exception {

        repository.claim(123, "control-node-1");

        assertTrue(
                repository.reservePublication(
                        123,
                        "publisher-1",
                        30_000
                ).isPresent()
        );

        assertFalse(
                coordinator.publishPending(123)
        );

        assertTrue(messages.isEmpty());
    }

    @Test
    void recoversUnpublishedPipeline()
            throws Exception {

        var original = repository.claim(
                123,
                "failed-coordinator"
        ).orElseThrow();

        assertTrue(
                coordinator.publishPending(123)
        );

        assertEquals(1, messages.size());

        assertEquals(
                original.taskId(),
                messages.get(0).taskId()
        );

        assertEquals(
                PublicationState.PUBLISHED,
                repository.get(123)
                        .orElseThrow()
                        .publicationState()
        );
    }

    @Test
    void recoversExpiredPublicationReservation()
            throws Exception {

        repository.claim(
                123,
                "failed-coordinator"
        );

        repository.reservePublication(
                123,
                "failed-publisher",
                1
        ).orElseThrow();

        Thread.sleep(30);

        assertTrue(
                coordinator.publishPending(123)
        );

        assertEquals(1, messages.size());
    }

    @Test
    void retainsReservationWhenPublicationFails()
            throws Exception {

        TaskPublisher failingPublisher = task -> {

            throw new JMSException(
                    "Simulated broker failure"
            );
        };

        var failingCoordinator =
                new DistributedPipelineCoordinator(
                        repository,
                        failingPublisher,
                        "failed-coordinator"
                );

        assertThrows(
                JMSException.class,
                () -> failingCoordinator.submitBook(123)
        );

        var record = repository.get(123)
                .orElseThrow();

        assertEquals(
                PipelineState.PENDING,
                record.state()
        );

        assertEquals(
                PublicationState.PUBLISHING,
                record.publicationState()
        );
    }

    @Test
    void recoveryServicePublishesPendingBook()
            throws Exception {

        repository.claim(
                123,
                "failed-coordinator"
        );

        try (
                var recovery =
                        new PublicationRecoveryService(
                                coordinator,
                                () -> List.of(123),
                                1000
                        )
        ) {

            recovery.recover();

            assertEquals(1, messages.size());

            assertEquals(
                    PublicationState.PUBLISHED,
                    repository.get(123)
                            .orElseThrow()
                            .publicationState()
            );
        }
    }

    @Test
    void rejectsConfirmationFromPreviousPublisher()
            throws Exception {

        var record = repository.claim(
                123,
                "control-node-1"
        ).orElseThrow();

        repository.reservePublication(
                123,
                "publisher-1",
                1
        ).orElseThrow();

        Thread.sleep(30);

        repository.reservePublication(
                123,
                "publisher-2",
                30_000
        ).orElseThrow();

        assertFalse(repository.markPublished(
                123,
                record.taskId(),
                record.attempt(),
                "publisher-1"
        ));

        assertTrue(repository.markPublished(
                123,
                record.taskId(),
                record.attempt(),
                "publisher-2"
        ));
    }
}
