package com.mindsweeper.indexing.messaging;

import com.google.gson.Gson;
import com.google.gson.JsonParseException;

import com.mindsweeper.indexing.BookBundleReceiver;
import com.mindsweeper.indexing.IndexingService;
import com.mindsweeper.indexing.IndexingReplicator;

import jakarta.jms.Connection;
import jakarta.jms.DeliveryMode;
import jakarta.jms.JMSException;
import jakarta.jms.Message;
import jakarta.jms.MessageConsumer;
import jakarta.jms.MessageProducer;
import jakarta.jms.Session;
import jakarta.jms.TextMessage;

import org.apache.activemq.ActiveMQConnectionFactory;
import org.apache.activemq.RedeliveryPolicy;

import java.io.IOException;
import java.net.InetAddress;

public final class IndexingMessageConsumer
        implements AutoCloseable {

    private final String brokerUrl;
    private final String queueName;
    private final String eventsQueueName;

    private final IndexingService indexingService;
    private final BookBundleReceiver bundleReceiver;
    private final IndexingReplicator replicator;

    private final String nodeId;
    private final String workerId;

    private final Gson gson = new Gson();

    private volatile boolean running;
    private volatile boolean connected;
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

        this.eventsQueueName = env(
                "ACTIVEMQ_EVENTS_QUEUE",
                "pipeline.events"
        );

        this.nodeId = env(
                "NODE_ID",
                resolveHostname()
        );

        this.workerId = env(
                "WORKER_ID",
                "indexing-" + nodeId + "-"
                        + ProcessHandle.current().pid()
        );

        if (queueName.equals(eventsQueueName)) {

            throw new IllegalArgumentException(
                    "Indexing and events queues must differ"
            );
        }
    }

    public boolean isReady() {

        return running && connected;
    }

    public synchronized void start() {

        if (consumerThread != null
                && consumerThread.isAlive()) {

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
                "Indexing consumer started: "
                        + queueName
        );
    }

    private void consumeLoop() {

        try {

            while (running) {

                try {

                    consumeFromBroker();

                } catch (JMSException e) {

                    if (running) {

                        System.err.println(
                                "ActiveMQ connection failed: "
                                        + e.getMessage()
                        );
                    }

                } finally {

                    connected = false;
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

        } finally {

            running = false;
            connected = false;
        }
    }

    private void consumeFromBroker()
            throws JMSException {

        ActiveMQConnectionFactory factory =
                new ActiveMQConnectionFactory(brokerUrl);

        RedeliveryPolicy policy = new RedeliveryPolicy();

        policy.setMaximumRedeliveries(3);
        policy.setInitialRedeliveryDelay(500);
        policy.setUseExponentialBackOff(true);
        policy.setBackOffMultiplier(2.0);

        factory.setRedeliveryPolicy(policy);

        Connection connection = null;
        Session session = null;
        MessageConsumer consumer = null;
        MessageProducer eventProducer = null;

        try {

            connection = factory.createConnection();

            activeConnection = connection;

            connection.setExceptionListener(
                    exception -> connected = false
            );

            session = connection.createSession(
                    Session.SESSION_TRANSACTED
            );

            consumer = session.createConsumer(
                    session.createQueue(queueName)
            );

            eventProducer = session.createProducer(
                    session.createQueue(eventsQueueName)
            );

            eventProducer.setDeliveryMode(
                    DeliveryMode.PERSISTENT
            );

            connection.start();

            connected = true;

            while (running && connected) {

                Message message = consumer.receive(1000);

                if (message != null) {

                    processMessage(
                            message,
                            session,
                            eventProducer
                    );
                }
            }

        } finally {

            connected = false;

            closeQuietly(eventProducer);
            closeQuietly(consumer);
            closeQuietly(session);
            closeQuietly(connection);

            activeConnection = null;
        }
    }

    private void processMessage(
            Message message,
            Session session,
            MessageProducer eventProducer
    ) throws JMSException {

        if (!(message instanceof TextMessage textMessage)) {

            session.commit();

            return;
        }

        PipelineEvent event;

        try {

            event = gson.fromJson(
                    textMessage.getText(),
                    PipelineEvent.class
            );

        } catch (JsonParseException e) {

            System.err.println(
                    "Invalid indexing message: "
                            + e.getMessage()
            );

            session.rollback();

            return;
        }

        if (!isValidIndexingEvent(event)) {

            session.commit();

            return;
        }

        try {

            System.out.println(
                    "Processing book "
                            + event.bookId()
                            + ", task "
                            + event.taskId()
            );

            bundleReceiver.receiveBook(
                    event.bookId(),
                    event.bundleUrl()
            );

            indexingService.updateBook(
                    event.bookId()
            );

            if (replicator != null) {

                replicator.replicate(
                        event.taskId(),
                        event.bookId(),
                        event.bundleUrl()
                );
            }

            int deliveryAttempt =
                    message.propertyExists("JMSXDeliveryCount")
                            ? message.getIntProperty(
                            "JMSXDeliveryCount"
                    )
                            : 1;

            publishIndexedEvent(
                    session,
                    eventProducer,
                    event,
                    deliveryAttempt
            );

            session.commit();

            System.out.println(
                    "INDEXED event committed: book="
                            + event.bookId()
                            + ", task="
                            + event.taskId()
            );

        } catch (InterruptedException e) {

            running = false;

            try {

                session.rollback();

            } finally {

                Thread.currentThread().interrupt();
            }

        } catch (Exception e) {

            System.err.println(
                    "Indexing failed for book "
                            + event.bookId()
                            + ": "
                            + e.getMessage()
            );
            e.printStackTrace();

            session.rollback();
        }
    }

    private void publishIndexedEvent(
            Session session,
            MessageProducer producer,
            PipelineEvent original,
            int deliveryAttempt
    ) throws JMSException {

        PipelineEvent event = new PipelineEvent(
                original.taskId(),
                original.bookId(),
                "INDEXING",
                "INDEXED",
                workerId,
                nodeId,
                deliveryAttempt,
                original.headerSha256(),
                original.bodySha256(),
                original.bundleUrl(),
                "Book indexed successfully",
                System.currentTimeMillis()
        );

        TextMessage message = session.createTextMessage(
                gson.toJson(event)
        );

        message.setJMSCorrelationID(
                original.taskId()
        );

        producer.send(message);
    }

    private boolean isValidIndexingEvent(
            PipelineEvent event
    ) {

        return event != null
                && event.taskId() != null
                && !event.taskId().isBlank()
                && event.bookId() > 0
                && "INGESTION".equalsIgnoreCase(
                event.stage()
        )
                && "INGESTED".equalsIgnoreCase(
                event.status()
        )
                && event.bundleUrl() != null
                && !event.bundleUrl().isBlank();
    }

    private static String resolveHostname() {

        try {

            return InetAddress
                    .getLocalHost()
                    .getHostName();

        } catch (Exception e) {

            return "localhost";
        }
    }

    private static String env(
            String name,
            String defaultValue
    ) {

        String value = System.getenv(name);

        return value == null || value.isBlank()
                ? defaultValue
                : value.strip();
    }

    private void closeQuietly(
            AutoCloseable resource
    ) {

        if (resource == null) {

            return;
        }

        try {

            resource.close();

        } catch (Exception e) {

            System.err.println(
                    "Error closing JMS resource: "
                            + e.getMessage()
            );
        }
    }

    @Override
    public synchronized void close() {

        running = false;
        connected = false;

        if (activeConnection != null) {

            closeQuietly(activeConnection);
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