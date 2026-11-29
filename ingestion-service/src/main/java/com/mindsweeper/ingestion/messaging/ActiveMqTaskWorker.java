package com.mindsweeper.ingestion.messaging;

import com.google.gson.Gson;
import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import com.mindsweeper.ingestion.IngestionCoordinator;
import com.mindsweeper.ingestion.IngestionOutcome;
import com.mindsweeper.ingestion.worker.RoleChangeListener;
import com.mindsweeper.ingestion.worker.WorkerContext;
import jakarta.jms.Connection;
import jakarta.jms.ConnectionFactory;
import jakarta.jms.DeliveryMode;
import jakarta.jms.JMSException;
import jakarta.jms.Message;
import jakarta.jms.MessageConsumer;
import jakarta.jms.MessageProducer;
import jakarta.jms.Queue;
import jakarta.jms.Session;
import jakarta.jms.TextMessage;
import org.apache.activemq.ActiveMQConnectionFactory;
import org.apache.activemq.ActiveMQPrefetchPolicy;
import org.apache.activemq.RedeliveryPolicy;

import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;

public class ActiveMqTaskWorker
        implements MessagingGateway, RoleChangeListener, AutoCloseable {

    private static final Gson JSON = new Gson();

    private final ActiveMqConfig config;
    private final IngestionCoordinator coordinator;
    private final ConnectionFactory connectionFactory;

    private final AtomicBoolean connected = new AtomicBoolean(false);
    private final AtomicBoolean consuming = new AtomicBoolean(false);

    private Connection connection;
    private Session consumerSession;
    private MessageConsumer consumer;

    public ActiveMqTaskWorker(
            ActiveMqConfig config,
            IngestionCoordinator coordinator
    ) {
        this(
                config,
                coordinator,
                createFactory(Objects.requireNonNull(config))
        );
    }

    public ActiveMqTaskWorker(
            ActiveMqConfig config,
            IngestionCoordinator coordinator,
            ConnectionFactory connectionFactory
    ) {
        this.config = Objects.requireNonNull(config);
        this.coordinator = Objects.requireNonNull(coordinator);
        this.connectionFactory = Objects.requireNonNull(connectionFactory);
    }

    private static ConnectionFactory createFactory(ActiveMqConfig config) {
        ActiveMQConnectionFactory factory =
                new ActiveMQConnectionFactory(config.brokerUrl());

        RedeliveryPolicy redeliveryPolicy = new RedeliveryPolicy();
        redeliveryPolicy.setMaximumRedeliveries(config.maxRedeliveries());
        redeliveryPolicy.setInitialRedeliveryDelay(
                config.initialRedeliveryDelayMs()
        );
        redeliveryPolicy.setRedeliveryDelay(
                config.initialRedeliveryDelayMs()
        );
        redeliveryPolicy.setUseExponentialBackOff(true);
        redeliveryPolicy.setBackOffMultiplier(2.0);
        factory.setRedeliveryPolicy(redeliveryPolicy);

        ActiveMQPrefetchPolicy prefetchPolicy = new ActiveMQPrefetchPolicy();
        prefetchPolicy.setQueuePrefetch(1);
        factory.setPrefetchPolicy(prefetchPolicy);

        return factory;
    }

    public synchronized void start() throws JMSException {
        if (!config.enabled() || connected.get()) {
            return;
        }

        connection = connectionFactory.createConnection();
        connection.start();
        connected.set(true);

        coordinator.workerContext().addListener(this);

        if (coordinator.workerContext().isIngestionActive()) {
            startConsumerInternal();
        }
    }

    @Override
    public synchronized void onRoleStateChanged(
            String role,
            boolean ingestionActive
    ) {
        if (!connected.get()) {
            return;
        }

        if (ingestionActive) {
            try {
                startConsumerInternal();
            } catch (JMSException ignored) {
            }
        } else {
            stopConsumerInternal();
        }
    }

    private synchronized void startConsumerInternal() throws JMSException {
        if (!connected.get() || consuming.get()) {
            return;
        }

        consumerSession = connection.createSession(
                false,
                Session.CLIENT_ACKNOWLEDGE
        );
        Queue queue = consumerSession.createQueue(config.ingestionQueue());
        consumer = consumerSession.createConsumer(queue);
        consumer.setMessageListener(this::handleIncomingMessage);
        consuming.set(true);
    }

    private synchronized void stopConsumerInternal() {
        consuming.set(false);

        if (consumer != null) {
            try {
                consumer.close();
            } catch (JMSException ignored) {
            }
            consumer = null;
        }

        if (consumerSession != null) {
            try {
                consumerSession.close();
            } catch (JMSException ignored) {
            }
            consumerSession = null;
        }
    }

    private void handleIncomingMessage(Message rawMessage) {
        if (!coordinator.workerContext().isIngestionActive()) {
            recoverConsumerSession();
            return;
        }

        if (!(rawMessage instanceof TextMessage textMessage)) {
            acknowledgeQuietly(rawMessage);
            return;
        }

        IngestionTaskMessage task;
        int deliveryAttempt;

        try {
            task = parseTaskMessage(textMessage.getText());
            deliveryAttempt = resolveAttempt(rawMessage, task.attempt());
        } catch (Exception e) {
            acknowledgeQuietly(rawMessage);
            return;
        }

        if (task.bookId() <= 0) {
            acknowledgeQuietly(rawMessage);
            return;
        }

        String taskId = (task.taskId() == null || task.taskId().isBlank())
                ? "jms-ingest-" + task.bookId() + "-" + UUID.randomUUID()
                : task.taskId();

        WorkerContext worker = coordinator.workerContext();

        publishPipelineEvent(new PipelineEventMessage(
                taskId,
                task.bookId(),
                "INGESTION",
                "CLAIMED",
                worker.workerId(),
                worker.nodeId(),
                deliveryAttempt,
                null,
                null,
                null,
                "Ingestion task claimed from ActiveMQ",
                System.currentTimeMillis()
        ));

        try {
            IngestionOutcome outcome = coordinator.ingest(
                    taskId,
                    task.bookId(),
                    deliveryAttempt
            );

            String bundleUrl = config.publicBaseUrl()
                    + "/ingest/books/" + task.bookId() + "/bundle";

            PipelineEventMessage completedEvent = new PipelineEventMessage(
                    outcome.taskId(),
                    outcome.bookId(),
                    "INGESTION",
                    "INGESTED",
                    outcome.workerId(),
                    outcome.nodeId(),
                    deliveryAttempt,
                    outcome.manifest().headerSha256(),
                    outcome.manifest().bodySha256(),
                    bundleUrl,
                    outcome.status(),
                    System.currentTimeMillis()
            );

            publishIndexingReady(completedEvent);
            publishPipelineEvent(completedEvent);

            rawMessage.acknowledge();

        } catch (Exception e) {
            publishPipelineEvent(new PipelineEventMessage(
                    taskId,
                    task.bookId(),
                    "INGESTION",
                    "FAILED",
                    worker.workerId(),
                    worker.nodeId(),
                    deliveryAttempt,
                    null,
                    null,
                    null,
                    e.getMessage() != null ? e.getMessage() : "ingestion_error",
                    System.currentTimeMillis()
            ));

            recoverConsumerSession();
        }
    }

    @Override
    public String enqueueIngestionTask(int bookId) {
        if (bookId <= 0) {
            throw new IllegalArgumentException("book_id must be positive");
        }

        String taskId = "task-" + bookId + "-" + UUID.randomUUID();
        IngestionTaskMessage payload = new IngestionTaskMessage(
                taskId,
                bookId,
                1,
                System.currentTimeMillis()
        );

        sendToQueue(config.ingestionQueue(), JSON.toJson(payload));
        return taskId;
    }

    @Override
    public void publishPipelineEvent(PipelineEventMessage event) {
        if (event == null || !connected.get()) {
            return;
        }
        sendToQueueQuietly(config.eventsQueue(), JSON.toJson(event));
    }

    @Override
    public void publishIndexingReady(PipelineEventMessage indexingTask) {
        if (indexingTask == null || !connected.get()) {
            return;
        }
        sendToQueueQuietly(config.indexingQueue(), JSON.toJson(indexingTask));
    }

    private void sendToQueue(String queueName, String jsonPayload) {
        if (!connected.get() || connection == null) {
            throw new IllegalStateException("ActiveMQ connection is not active");
        }

        try (Session session = connection.createSession(
                false,
                Session.AUTO_ACKNOWLEDGE
        )) {
            Queue destination = session.createQueue(queueName);
            try (MessageProducer producer = session.createProducer(destination)) {
                producer.setDeliveryMode(DeliveryMode.PERSISTENT);
                TextMessage message = session.createTextMessage(jsonPayload);
                producer.send(message);
            }
        } catch (JMSException e) {
            throw new IllegalStateException(
                    "Failed to publish message to queue " + queueName,
                    e
            );
        }
    }

    private void sendToQueueQuietly(String queueName, String jsonPayload) {
        try {
            sendToQueue(queueName, jsonPayload);
        } catch (Exception ignored) {
        }
    }

    private synchronized void recoverConsumerSession() {
        if (consumerSession != null) {
            try {
                consumerSession.recover();
            } catch (JMSException ignored) {
            }
        }
    }

    private static void acknowledgeQuietly(Message message) {
        try {
            message.acknowledge();
        } catch (JMSException ignored) {
        }
    }

    private static IngestionTaskMessage parseTaskMessage(String raw) {
        JsonObject obj = JsonParser.parseString(raw).getAsJsonObject();

        String taskId = null;
        if (obj.has("taskId") && !obj.get("taskId").isJsonNull()) {
            taskId = obj.get("taskId").getAsString();
        } else if (obj.has("task_id") && !obj.get("task_id").isJsonNull()) {
            taskId = obj.get("task_id").getAsString();
        }

        int bookId = -1;
        if (obj.has("bookId") && !obj.get("bookId").isJsonNull()) {
            bookId = obj.get("bookId").getAsInt();
        } else if (obj.has("book_id") && !obj.get("book_id").isJsonNull()) {
            bookId = obj.get("book_id").getAsInt();
        }

        int attempt = 1;
        if (obj.has("attempt") && !obj.get("attempt").isJsonNull()) {
            attempt = Math.max(1, obj.get("attempt").getAsInt());
        }

        long timestamp = System.currentTimeMillis();
        if (obj.has("timestamp") && !obj.get("timestamp").isJsonNull()) {
            timestamp = obj.get("timestamp").getAsLong();
        }

        return new IngestionTaskMessage(taskId, bookId, attempt, timestamp);
    }

    private static int resolveAttempt(Message message, int fallbackAttempt) {
        try {
            if (message.propertyExists("JMSXDeliveryCount")) {
                int deliveryCount = message.getIntProperty("JMSXDeliveryCount");
                if (deliveryCount > 0) {
                    return deliveryCount;
                }
            }
        } catch (JMSException ignored) {
        }
        return Math.max(1, fallbackAttempt);
    }

    @Override
    public boolean isConnected() {
        return connected.get();
    }

    @Override
    public boolean isConsuming() {
        return consuming.get();
    }

    @Override
    public synchronized void close() {
        coordinator.workerContext().removeListener(this);
        stopConsumerInternal();
        connected.set(false);

        if (connection != null) {
            try {
                connection.close();
            } catch (JMSException ignored) {
            }
            connection = null;
        }
    }
}
