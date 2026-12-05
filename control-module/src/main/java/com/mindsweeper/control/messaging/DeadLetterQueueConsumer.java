package com.mindsweeper.control.messaging;

import com.google.gson.Gson;
import com.google.gson.JsonParseException;

import com.mindsweeper.control.state.ConsulStateRepository;

import jakarta.jms.*;

import org.apache.activemq.ActiveMQConnectionFactory;
import org.apache.activemq.RedeliveryPolicy;
import org.apache.activemq.command.ActiveMQMessage;
import org.apache.activemq.command.ActiveMQDestination;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Objects;

public final class DeadLetterQueueConsumer
        implements AutoCloseable {

    private static final Logger LOG =
            LoggerFactory.getLogger(
                    DeadLetterQueueConsumer.class
            );

    private static final long RECONNECT_DELAY_MS = 2000;
    private static final long RECEIVE_TIMEOUT_MS = 1000;

    private final MessagingConfig config;
    private final ConsulStateRepository repository;

    private final Gson gson = new Gson();

    private final String dlqName =
            System.getenv().getOrDefault(
                    "ACTIVEMQ_DLQ",
                    "ActiveMQ.DLQ"
            );

    private final String indexingQueue =
            System.getenv().getOrDefault(
                    "ACTIVEMQ_INDEXING_QUEUE",
                    "indexing.tasks"
            );

    private final String quarantineQueue =
            System.getenv().getOrDefault(
                    "ACTIVEMQ_QUARANTINE_QUEUE",
                    "control.dlq.quarantine"
            );

    private volatile boolean running;
    private volatile boolean ready;

    private Thread worker;

    public DeadLetterQueueConsumer(
            MessagingConfig config,
            ConsulStateRepository repository
    ) {

        this.config = Objects.requireNonNull(config);

        this.repository =
                Objects.requireNonNull(repository);

        if (dlqName.equals(quarantineQueue)) {

            throw new IllegalArgumentException(
                    "DLQ and quarantine queue must differ"
            );
        }
    }

    public synchronized void start() {

        if (running) {
            return;
        }

        running = true;

        worker = new Thread(
                this::consumeLoop,
                "dead-letter-queue-consumer"
        );

        worker.setDaemon(true);
        worker.start();
    }

    private void consumeLoop() {

        var factory =
                new ActiveMQConnectionFactory(
                        config.brokerUrl()
                );

        var policy = new RedeliveryPolicy();

        // Do not discard terminal messages when
        // Consul is temporarily unavailable.
        policy.setMaximumRedeliveries(-1);

        policy.setInitialRedeliveryDelay(
                config.redeliveryDelayMs()
        );

        policy.setRedeliveryDelay(
                config.redeliveryDelayMs()
        );

        factory.setRedeliveryPolicy(policy);

        while (running) {

            try (
                    Connection connection =
                            factory.createConnection();

                    Session session =
                            connection.createSession(
                                    true,
                                    Session.SESSION_TRANSACTED
                            );

                    MessageConsumer consumer =
                            session.createConsumer(
                                    session.createQueue(dlqName)
                            );

                    MessageProducer quarantine =
                            session.createProducer(
                                    session.createQueue(
                                            quarantineQueue
                                    )
                            )
            ) {

                quarantine.setDeliveryMode(
                        DeliveryMode.PERSISTENT
                );

                connection.setExceptionListener(e -> {

                    ready = false;

                    LOG.warn(
                            "DLQ broker connection lost",
                            e
                    );
                });

                connection.start();

                ready = true;

                LOG.info(
                        "Connected to terminal failure queue: {}",
                        dlqName
                );

                while (running && ready) {

                    Message message = consumer.receive(
                            RECEIVE_TIMEOUT_MS
                    );

                    if (message != null) {

                        handleMessage(
                                message,
                                session,
                                quarantine
                        );
                    }
                }

            } catch (Exception e) {

                if (running) {

                    LOG.warn(
                            "DLQ consumer disconnected. "
                                    + "Reconnecting...",
                            e
                    );
                }

            } finally {

                ready = false;
            }

            if (running) {

                try {

                    Thread.sleep(RECONNECT_DELAY_MS);

                } catch (InterruptedException e) {

                    Thread.currentThread().interrupt();
                    break;
                }
            }
        }

        ready = false;
    }

    private void handleMessage(
            Message message,
            Session session,
            MessageProducer quarantine
    ) throws JMSException {

        try {

            String originalQueue =
                    getOriginalQueue(message);

            String stage;

            if (config.ingestionQueue()
                    .equals(originalQueue)) {

                stage = "INGESTION";

            } else if (indexingQueue
                    .equals(originalQueue)) {

                stage = "INDEXING";

            } else {

                archive(
                        message,
                        "Unsupported original destination",
                        session,
                        quarantine
                );

                session.commit();
                return;
            }

            if (!(message instanceof TextMessage text)) {

                archive(
                        message,
                        "Unsupported message type",
                        session,
                        quarantine
                );

                session.commit();
                return;
            }

            FailedTask task;

            try {

                task = gson.fromJson(
                        text.getText(),
                        FailedTask.class
                );

            } catch (JsonParseException e) {

                archive(
                        message,
                        "Malformed JSON",
                        session,
                        quarantine
                );

                session.commit();
                return;
            }

            if (task == null
                    || task.bookId() <= 0
                    || task.taskId() == null
                    || task.taskId().isBlank()) {

                archive(
                        message,
                        "Invalid task payload",
                        session,
                        quarantine
                );

                session.commit();
                return;
            }

            String error =
                    "ActiveMQ redelivery exhausted: "
                            + originalQueue;

            boolean updated =
                    repository.markTerminalFailure(
                            task.bookId(),
                            task.taskId(),
                            stage,
                            error
                    );

            LOG.warn(
                    "Terminal failure: book={}, task={}, "
                            + "stage={}, applied={}",
                    task.bookId(),
                    task.taskId(),
                    stage,
                    updated
            );

            archive(
                    message,
                    updated
                            ? "Terminal failure registered"
                            : "Failure not applicable to current state",
                    session,
                    quarantine
            );

            session.commit();

        } catch (InterruptedException e) {

            Thread.currentThread().interrupt();

            session.rollback();

            ready = false;

        } catch (Exception e) {

            LOG.error(
                    "DLQ processing failed",
                    e
            );

            session.rollback();
        }
    }

    private String getOriginalQueue(Message message) {

        if (message instanceof ActiveMQMessage activeMq) {

            ActiveMQDestination destination =
                    activeMq.getOriginalDestination();

            if (destination != null) {

                return destination.getPhysicalName();
            }
        }

        return "";
    }

    private void archive(
            Message original,
            String reason,
            Session session,
            MessageProducer quarantine
    ) throws JMSException {

        String body =
                original instanceof TextMessage text
                        ? text.getText()
                        : "";

        TextMessage archived =
                session.createTextMessage(body);

        archived.setStringProperty(
                "reason",
                reason
        );

        archived.setStringProperty(
                "originalQueue",
                getOriginalQueue(original)
        );

        archived.setStringProperty(
                "originalMessageId",
                original.getJMSMessageID()
        );

        quarantine.send(archived);
    }

    public boolean isReady() {

        return running && ready;
    }

    @Override
    public synchronized void close() {

        running = false;
        ready = false;

        if (worker != null) {

            worker.interrupt();

            try {

                worker.join(5000);

            } catch (InterruptedException e) {

                Thread.currentThread().interrupt();
            }

            worker = null;
        }
    }

    private record FailedTask(
            String taskId,
            int bookId
    ) {}
}
