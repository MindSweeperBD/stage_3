package com.mindsweeper.control.messaging;

import com.google.gson.Gson;
import com.google.gson.JsonParseException;

import jakarta.jms.*;

import org.apache.activemq.ActiveMQConnectionFactory;
import org.apache.activemq.RedeliveryPolicy;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Objects;

public final class PipelineEventConsumer
        implements AutoCloseable {

    private static final Logger LOG =
            LoggerFactory.getLogger(
                    PipelineEventConsumer.class
            );

    private static final long RECONNECT_DELAY_MS = 2000;
    private static final long RECEIVE_TIMEOUT_MS = 1000;

    private final MessagingConfig config;
    private final PipelineEventHandler handler;
    private final ConnectionFactory factory;

    private final Gson gson = new Gson();

    private volatile boolean running;
    private volatile boolean ready;

    private Thread worker;

    public PipelineEventConsumer(
            MessagingConfig config,
            PipelineEventHandler handler
    ) {

        this(config, handler, createFactory(config));
    }

    public PipelineEventConsumer(
            MessagingConfig config,
            PipelineEventHandler handler,
            ConnectionFactory factory
    ) {

        this.config = Objects.requireNonNull(config);
        this.handler = Objects.requireNonNull(handler);
        this.factory = Objects.requireNonNull(factory);
    }

    private static ConnectionFactory createFactory(
            MessagingConfig config
    ) {

        var factory = new ActiveMQConnectionFactory(
                config.brokerUrl()
        );

        var policy = new RedeliveryPolicy();

        policy.setMaximumRedeliveries(
                config.maxRedeliveries()
        );

        policy.setInitialRedeliveryDelay(
                config.redeliveryDelayMs()
        );

        policy.setRedeliveryDelay(
                config.redeliveryDelayMs()
        );

        factory.setRedeliveryPolicy(policy);

        return factory;
    }

    public synchronized void start() {

        if (running) {
            return;
        }

        running = true;

        worker = new Thread(
                this::consumeLoop,
                "pipeline-event-consumer"
        );

        worker.setDaemon(true);
        worker.start();
    }

    private void consumeLoop() {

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
                                    session.createQueue(
                                            config.eventsQueue()
                                    )
                            )
            ) {

                connection.setExceptionListener(e -> {

                    ready = false;

                    LOG.warn(
                            "Pipeline broker connection lost",
                            e
                    );
                });

                connection.start();

                ready = true;

                LOG.info(
                        "Connected to pipeline events queue: {}",
                        config.eventsQueue()
                );

                while (running && ready) {

                    Message message = consumer.receive(
                            RECEIVE_TIMEOUT_MS
                    );

                    if (message != null) {
                        handleMessage(message, session);
                    }
                }

            } catch (Exception e) {

                if (running) {

                    LOG.warn(
                            "Pipeline consumer disconnected. "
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
            Session session
    ) throws JMSException {

        try {

            if (!(message instanceof TextMessage text)) {

                LOG.warn(
                        "Ignoring non-text pipeline event"
                );

                session.commit();
                return;
            }

            PipelineEventMessage event;

            try {

                event = gson.fromJson(
                        text.getText(),
                        PipelineEventMessage.class
                );

            } catch (JsonParseException e) {

                LOG.warn(
                        "Malformed pipeline event",
                        e
                );

                session.commit();
                return;
            }

            handler.handle(event);

            session.commit();

        } catch (InterruptedException e) {

            Thread.currentThread().interrupt();

            session.rollback();

            ready = false;

        } catch (Exception e) {

            LOG.error(
                    "Pipeline event processing failed",
                    e
            );

            session.rollback();
        }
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
}
