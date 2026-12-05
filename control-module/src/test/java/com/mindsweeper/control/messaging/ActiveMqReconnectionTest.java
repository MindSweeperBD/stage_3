package com.mindsweeper.control.messaging;

import com.mindsweeper.control.state.ConsulStateRepository;
import com.mindsweeper.control.state.VersionedStore;

import org.apache.activemq.broker.BrokerService;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;

import static org.junit.jupiter.api.Assertions.*;

class ActiveMqReconnectionTest {

    private BrokerService broker;

    private PipelineEventConsumer eventConsumer;

    private DeadLetterQueueConsumer dlqConsumer;

    private String brokerUrl;

    private void startBroker(String address)
            throws Exception {

        broker = new BrokerService();

        broker.setBrokerName(
                "test-" + UUID.randomUUID()
        );

        broker.setPersistent(false);
        broker.setUseJmx(false);
        broker.setUseShutdownHook(false);

        var connector = broker.addConnector(address);

        broker.start();
        broker.waitUntilStarted();

        brokerUrl = connector
                .getPublishableConnectString();
    }

    private void stopBroker() throws Exception {

        if (broker != null) {

            broker.stop();
            broker.waitUntilStopped();

            broker = null;
        }
    }

    private MessagingConfig messagingConfig() {

        return new MessagingConfig(
                brokerUrl,
                "test.ingestion.tasks",
                "test.pipeline.events",
                3,
                100
        );
    }

    private ConsulStateRepository repository() {

        return new ConsulStateRepository(
                new TestVersionedStore()
        );
    }

    private void startConsumers() {

        var repository = repository();

        var config = messagingConfig();

        eventConsumer = new PipelineEventConsumer(
                config,
                new PipelineEventHandler(repository)
        );

        dlqConsumer = new DeadLetterQueueConsumer(
                config,
                repository
        );

        eventConsumer.start();
        dlqConsumer.start();
    }

    private static void awaitCondition(
            BooleanSupplier condition,
            long timeoutSeconds
    ) throws InterruptedException {

        long deadline = System.nanoTime()
                + TimeUnit.SECONDS.toNanos(
                        timeoutSeconds
                );

        while (!condition.getAsBoolean()) {

            if (System.nanoTime() >= deadline) {

                fail("Condition not reached within "
                        + timeoutSeconds
                        + " seconds");
            }

            Thread.sleep(100);
        }
    }

    @Test
    void consumersInitiallyNotReady()
            throws Exception {

        startBroker("tcp://127.0.0.1:0");

        var repository = repository();

        eventConsumer = new PipelineEventConsumer(
                messagingConfig(),
                new PipelineEventHandler(repository)
        );

        dlqConsumer = new DeadLetterQueueConsumer(
                messagingConfig(),
                repository
        );

        assertFalse(eventConsumer.isReady());
        assertFalse(dlqConsumer.isReady());
    }

    @Test
    void consumersBecomeReadyAfterConnection()
            throws Exception {

        startBroker("tcp://127.0.0.1:0");

        startConsumers();

        awaitCondition(
                () -> eventConsumer.isReady()
                        && dlqConsumer.isReady(),
                15
        );

        assertTrue(eventConsumer.isReady());
        assertTrue(dlqConsumer.isReady());
    }

    @Test
    void consumersDetectBrokerFailure()
            throws Exception {

        startBroker("tcp://127.0.0.1:0");

        startConsumers();

        awaitCondition(
                () -> eventConsumer.isReady()
                        && dlqConsumer.isReady(),
                15
        );

        stopBroker();

        awaitCondition(
                () -> !eventConsumer.isReady()
                        && !dlqConsumer.isReady(),
                15
        );

        assertFalse(eventConsumer.isReady());
        assertFalse(dlqConsumer.isReady());
    }

    @Test
    void consumersReconnectAfterBrokerRestart()
            throws Exception {

        startBroker("tcp://127.0.0.1:0");

        String originalAddress = brokerUrl;

        startConsumers();

        awaitCondition(
                () -> eventConsumer.isReady()
                        && dlqConsumer.isReady(),
                15
        );

        stopBroker();

        awaitCondition(
                () -> !eventConsumer.isReady()
                        && !dlqConsumer.isReady(),
                15
        );

        startBroker(originalAddress);

        awaitCondition(
                () -> eventConsumer.isReady()
                        && dlqConsumer.isReady(),
                20
        );

        assertTrue(eventConsumer.isReady());
        assertTrue(dlqConsumer.isReady());
    }

    @Test
    void consumersBecomeNotReadyAfterClose()
            throws Exception {

        startBroker("tcp://127.0.0.1:0");

        startConsumers();

        awaitCondition(
                () -> eventConsumer.isReady()
                        && dlqConsumer.isReady(),
                15
        );

        eventConsumer.close();
        dlqConsumer.close();

        assertFalse(eventConsumer.isReady());
        assertFalse(dlqConsumer.isReady());
    }

    @Test
    void repeatedStartDoesNotBreakConsumers()
            throws Exception {

        startBroker("tcp://127.0.0.1:0");

        startConsumers();

        eventConsumer.start();
        dlqConsumer.start();

        awaitCondition(
                () -> eventConsumer.isReady()
                        && dlqConsumer.isReady(),
                15
        );

        assertTrue(eventConsumer.isReady());
        assertTrue(dlqConsumer.isReady());
    }

    @AfterEach
    void tearDown() throws Exception {

        try {

            if (eventConsumer != null) {

                eventConsumer.close();
            }

        } finally {

            try {

                if (dlqConsumer != null) {

                    dlqConsumer.close();
                }

            } finally {

                stopBroker();
            }
        }
    }

    private static final class TestVersionedStore
            implements VersionedStore {

        private final Map<Integer, VersionedValue> data =
                new HashMap<>();

        @Override
        public synchronized Optional<VersionedValue> read(
                int bookId
        ) {

            return Optional.ofNullable(
                    data.get(bookId)
            );
        }

        @Override
        public synchronized boolean compareAndSet(
                int bookId,
                long expectedVersion,
                String json
        ) {

            VersionedValue current = data.get(bookId);

            long currentVersion = current == null
                    ? 0
                    : current.version();

            if (currentVersion != expectedVersion) {

                return false;
            }

            data.put(
                    bookId,
                    new VersionedValue(
                            currentVersion + 1,
                            json
                    )
            );

            return true;
        }

        @Override
        public synchronized List<Integer> listBookIds() {

            return data.keySet()
                    .stream()
                    .sorted()
                    .toList();
        }
    }
}
