package com.mindsweeper.control.messaging;

import com.google.gson.Gson;
import com.google.gson.JsonParseException;

import com.mindsweeper.control.state.ConsulStateRepository;

import jakarta.jms.*;

import org.apache.activemq.ActiveMQConnectionFactory;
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

    private Connection connection;
    private Session session;
    private MessageConsumer consumer;
    private MessageProducer quarantine;

    public DeadLetterQueueConsumer(
            MessagingConfig config,
            ConsulStateRepository repository
    ) {

        this.config = Objects.requireNonNull(config);

        this.repository =
                Objects.requireNonNull(repository);
    }

    public synchronized void start()
            throws JMSException {

        if (connection != null) {
            return;
        }

        try {

            var factory =
                    new ActiveMQConnectionFactory(
                            config.brokerUrl()
                    );

            connection = factory.createConnection();

            session = connection.createSession(
                    true,
                    Session.SESSION_TRANSACTED
            );

            consumer = session.createConsumer(
                    session.createQueue(dlqName)
            );

            quarantine = session.createProducer(
                    session.createQueue(
                            "control.dlq.quarantine"
                    )
            );

            quarantine.setDeliveryMode(
                    DeliveryMode.PERSISTENT
            );

            consumer.setMessageListener(
                    this::handleMessage
            );

            connection.start();

            LOG.info(
                    "Listening for terminal failures on {}",
                    dlqName
            );

        } catch (JMSException e) {

            close();
            throw e;
        }
    }

    private void handleMessage(Message message) {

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

                quarantine(message,
                        "Unsupported original destination");

                session.commit();
                return;
            }

            if (!(message instanceof TextMessage text)) {

                quarantine(message,
                        "Unsupported message type");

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

                quarantine(message,
                        "Malformed JSON");

                session.commit();
                return;
            }

            if (task == null
                    || task.bookId() <= 0
                    || task.taskId() == null
                    || task.taskId().isBlank()) {

                quarantine(message,
                        "Invalid task payload");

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

            // Preserve terminal messages for auditing.
            quarantine(message,
                    updated
                            ? "Terminal failure registered"
                            : "Failure not applicable to current state");

            session.commit();

        } catch (InterruptedException e) {

            Thread.currentThread().interrupt();
            rollback();

        } catch (Exception e) {

            LOG.error(
                    "DLQ processing failed",
                    e
            );

            rollback();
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

    private void quarantine(
            Message original,
            String reason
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

    private void rollback() {

        try {

            if (session != null) {
                session.rollback();
            }

        } catch (JMSException e) {

            LOG.error(
                    "DLQ rollback failed",
                    e
            );
        }
    }

    @Override
    public synchronized void close() {

        if (connection != null) {

            try {

                connection.close();

            } catch (JMSException e) {

                LOG.warn(
                        "DLQ connection close failed",
                        e
                );
            }
        }

        consumer = null;
        quarantine = null;
        session = null;
        connection = null;
    }

    private record FailedTask(
            String taskId,
            int bookId
    ) {}
}
