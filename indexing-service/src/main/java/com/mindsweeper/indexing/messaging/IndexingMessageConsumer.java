package com.mindsweeper.indexing.messaging;

import com.google.gson.Gson;
import com.google.gson.JsonParseException;
import com.mindsweeper.indexing.BookBundleReceiver;
import com.mindsweeper.indexing.IndexingService;
import jakarta.jms.Connection;
import jakarta.jms.JMSException;
import jakarta.jms.Message;
import jakarta.jms.MessageConsumer;
import jakarta.jms.Session;
import jakarta.jms.TextMessage;
import org.apache.activemq.ActiveMQConnectionFactory;
import org.apache.activemq.RedeliveryPolicy;
import com.mindsweeper.indexing.IndexingReplicator;
import java.io.IOException;

public final class IndexingMessageConsumer implements AutoCloseable {

    private final String brokerUrl;
    private final String queueName;
    private final IndexingService indexingService;
    private final BookBundleReceiver bundleReceiver;
    private final Gson gson;
    private final IndexingReplicator replicator;

    private volatile boolean running;
    private volatile Connection activeConnection;
    private Thread consumerThread;

    public IndexingMessageConsumer(
            String brokerUrl,
            String queueName,
            IndexingService indexingService,
            BookBundleReceiver bundleReceiver
    ) {
        this(
                brokerUrl,
                queueName,
                indexingService,
                bundleReceiver,
                null
        );
    }

    public IndexingMessageConsumer(
            String brokerUrl,
            String queueName,
            IndexingService indexingService,
            BookBundleReceiver bundleReceiver,
            IndexingReplicator replicator
    ) {
        this.brokerUrl = brokerUrl;
        this.queueName = queueName;
        this.indexingService = indexingService;
        this.bundleReceiver = bundleReceiver;
        this.replicator = replicator;
        this.gson = new Gson();
    }

    public synchronized void start() {

        if (running) {
            return;
        }

        running = true;

        consumerThread = new Thread(
                this::consumeLoop,
                "indexing-message-consumer"
        );

        consumerThread.setDaemon(true);
        consumerThread.start();

        System.out.println(
                "Indexing message consumer started. Queue: "
                        + queueName
        );
    }

    private void consumeLoop() {

        while (running) {

            try {
                consumeFromBroker();

            } catch (JMSException e) {

                if (running) {
                    System.err.println(
                            "ActiveMQ connection failed: "
                                    + e.getMessage()
                    );

                    System.err.println(
                            "Retrying connection in 2 seconds..."
                    );
                }

            } finally {
                activeConnection = null;
            }

            if (running) {
                try {
                    Thread.sleep(2000);

                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    break;
                }
            }
        }

        System.out.println(
                "Indexing message consumer stopped."
        );
    }

    private void consumeFromBroker() throws JMSException {

        ActiveMQConnectionFactory connectionFactory =
                new ActiveMQConnectionFactory(brokerUrl);

        RedeliveryPolicy redeliveryPolicy =
                new RedeliveryPolicy();

        redeliveryPolicy.setMaximumRedeliveries(3);
        redeliveryPolicy.setInitialRedeliveryDelay(500);
        redeliveryPolicy.setUseExponentialBackOff(true);
        redeliveryPolicy.setBackOffMultiplier(2.0);

        connectionFactory.setRedeliveryPolicy(redeliveryPolicy);

        Connection connection = null;
        Session session = null;
        MessageConsumer consumer = null;

        try {
            connection = connectionFactory.createConnection();
            activeConnection = connection;

            session = connection.createSession(
                    Session.SESSION_TRANSACTED
            );

            consumer = session.createConsumer(
                    session.createQueue(queueName)
            );

            connection.start();

            System.out.println(
                    "Connected to ActiveMQ. Listening on "
                            + queueName
            );

            while (running) {

                Message message = consumer.receive(1000);

                if (message == null) {
                    continue;
                }

                processMessage(message, session);
            }

        } finally {

            closeQuietly(consumer);
            closeQuietly(session);
            closeQuietly(connection);

            activeConnection = null;
        }
    }

    private void processMessage(
            Message message,
            Session session
    ) {

        if (!(message instanceof TextMessage textMessage)) {

            System.err.println(
                    "Ignoring non-text ActiveMQ message"
            );

            commitQuietly(session);
            return;
        }

        PipelineEvent event;

        try {
            event = gson.fromJson(
                    textMessage.getText(),
                    PipelineEvent.class
            );

        } catch (JsonParseException | JMSException e) {

            System.err.println(
                    "Could not read or parse ActiveMQ message: "
                            + e.getMessage()
            );

            rollbackQuietly(session);
            return;
        }

        if (!isValidIndexingEvent(event)) {

            System.err.println(
                    "Ignoring message that is not a valid "
                            + "INGESTION/INGESTED event"
            );

            commitQuietly(session);
            return;
        }

        try {

            System.out.println(
                    "Received indexing task. Book ID: "
                            + event.bookId()
                            + ", Task ID: "
                            + event.taskId()
            );
            System.out.println("Bundle URL received: " + event.bundleUrl());

            boolean downloaded = bundleReceiver.receiveBook(
                    event.bookId(),
                    event.bundleUrl()
            );

            if (downloaded) {
                System.out.println(
                        "Book downloaded into local datalake: "
                                + event.bookId()
                );
            } else {
                System.out.println(
                        "An identical local copy already exists: "
                                + event.bookId()
                );
            }

            indexingService.updateBook(event.bookId());

            if (replicator != null) {
                try {
                    replicator.replicate(
                            event.taskId(),
                            event.bookId(),
                            event.bundleUrl()
                    );

                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw e;

                } catch (IOException e) {
                    throw new JMSException(
                            "Could not replicate book "
                                    + event.bookId()
                                    + ": "
                                    + e.getMessage()
                    );
                }
            }

            session.commit();

            System.out.println(
                    "Book indexed successfully: "
                            + event.bookId()
            );

        } catch (InterruptedException e) {

            rollbackQuietly(session);

            Thread.currentThread().interrupt();
            running = false;

        } catch (Exception e) {

            System.err.println(
                    "Failed to process book "
                            + event.bookId()
                            + ": "
                            + e.getMessage()
            );
            e.printStackTrace(System.err);

            rollbackQuietly(session);
        }
    }

    private boolean isValidIndexingEvent(PipelineEvent event) {

        return event != null
                && event.taskId() != null
                && !event.taskId().isBlank()
                && event.bookId() > 0
                && "INGESTION".equalsIgnoreCase(event.stage())
                && "INGESTED".equalsIgnoreCase(event.status())
                && event.bundleUrl() != null
                && !event.bundleUrl().isBlank();
    }

    private void commitQuietly(Session session) {
        try {
            session.commit();
        } catch (JMSException e) {
            System.err.println(
                    "Could not commit ignored message: "
                            + e.getMessage()
            );
        }
    }

    private void rollbackQuietly(Session session) {
        try {
            session.rollback();
            System.err.println(
                    "Message rolled back. ActiveMQ may redeliver it."
            );
        } catch (JMSException e) {
            System.err.println(
                    "Could not roll back message: "
                            + e.getMessage()
            );
        }
    }

    private void closeQuietly(AutoCloseable resource) {
        if (resource == null) {
            return;
        }

        try {
            resource.close();
        } catch (Exception e) {
            System.err.println(
                    "Error closing ActiveMQ resource: "
                            + e.getMessage()
            );
        }
    }

    @Override
    public synchronized void close() {

        running = false;

        Connection connection = activeConnection;

        if (connection != null) {
            closeQuietly(connection);
        }

        if (consumerThread != null) {
            consumerThread.interrupt();
        }
    }

    private record PipelineEvent(
            String taskId,
            int bookId,
            String stage,
            String status,
            String workerId,
            String nodeId,
            int attempt,
            String headerSha256,
            String bodySha256,
            String bundleUrl,
            String message,
            long timestamp
    ) {}
}
