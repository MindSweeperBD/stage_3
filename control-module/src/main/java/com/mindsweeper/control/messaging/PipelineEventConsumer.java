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

    private final MessagingConfig config;
    private final PipelineEventHandler handler;
    private final ConnectionFactory factory;

    private final Gson gson = new Gson();

    private Connection connection;
    private Session session;
    private MessageConsumer consumer;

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

    public synchronized void start()
            throws JMSException {

        if (connection != null) {
            return;
        }

        try {

            connection = factory.createConnection();

            session = connection.createSession(
                    true,
                    Session.SESSION_TRANSACTED
            );

            var queue = session.createQueue(
                    config.eventsQueue()
            );

            consumer = session.createConsumer(queue);

            consumer.setMessageListener(
                    this::handleMessage
            );

            connection.start();

            LOG.info(
                    "Listening for pipeline events on {}",
                    config.eventsQueue()
            );

        } catch (JMSException e) {

            close();
            throw e;
        }
    }

    private void handleMessage(Message message) {

        try {

            if (!(message instanceof TextMessage text)) {

                LOG.warn("Ignoring non-text pipeline event");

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

                LOG.error(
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

            rollback();

        } catch (Exception e) {

            LOG.error(
                    "Pipeline event processing failed",
                    e
            );

            rollback();
        }
    }

    private void rollback() {

        try {

            if (session != null) {
                session.rollback();
            }

        } catch (JMSException e) {

            LOG.error(
                    "Unable to roll back event consumption",
                    e
            );
        }
    }

    @Override
    public synchronized void close() {

        if (consumer != null) {

            try {
                consumer.close();
            } catch (JMSException e) {
                LOG.warn("Consumer close failed", e);
            }

            consumer = null;
        }

        if (session != null) {

            try {
                session.close();
            } catch (JMSException e) {
                LOG.warn("Session close failed", e);
            }

            session = null;
        }

        if (connection != null) {

            try {
                connection.close();
            } catch (JMSException e) {
                LOG.warn("Connection close failed", e);
            }

            connection = null;
        }
    }
}
