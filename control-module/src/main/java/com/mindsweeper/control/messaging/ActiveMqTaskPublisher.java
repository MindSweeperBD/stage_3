package com.mindsweeper.control.messaging;

import com.google.gson.Gson;

import jakarta.jms.Connection;
import jakarta.jms.ConnectionFactory;
import jakarta.jms.DeliveryMode;
import jakarta.jms.JMSException;
import jakarta.jms.MessageProducer;
import jakarta.jms.Session;

import org.apache.activemq.ActiveMQConnectionFactory;

import java.util.Objects;

public final class ActiveMqTaskPublisher
        implements TaskPublisher {

    private final MessagingConfig config;
    private final ConnectionFactory factory;

    private final Gson gson = new Gson();

    public ActiveMqTaskPublisher(
            MessagingConfig config
    ) {

        this(
                config,
                new ActiveMQConnectionFactory(
                        config.brokerUrl()
                )
        );
    }

    public ActiveMqTaskPublisher(
            MessagingConfig config,
            ConnectionFactory factory
    ) {

        this.config = Objects.requireNonNull(config);
        this.factory = Objects.requireNonNull(factory);
    }

    @Override
    public void publish(IngestionTaskMessage task)
            throws JMSException {

        Objects.requireNonNull(task);

        if (task.bookId() <= 0
                || task.taskId() == null
                || task.taskId().isBlank()
                || task.attempt() < 1) {

            throw new IllegalArgumentException(
                    "Invalid ingestion task"
            );
        }

        try (
                Connection connection =
                        factory.createConnection();

                Session session =
                        connection.createSession(
                                false,
                                Session.AUTO_ACKNOWLEDGE
                        )
        ) {

            var queue = session.createQueue(
                    config.ingestionQueue()
            );

            try (
                    MessageProducer producer =
                            session.createProducer(queue)
            ) {

                producer.setDeliveryMode(
                        DeliveryMode.PERSISTENT
                );

                var message = session.createTextMessage(
                        gson.toJson(task)
                );

                message.setJMSCorrelationID(
                        task.taskId()
                );

                producer.send(message);
            }
        }
    }
}
